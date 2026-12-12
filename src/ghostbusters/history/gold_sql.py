"""Spark SQL for build_gold (plan 6.1 events, 6.2 reposts, 5.5 fact tables).

Kept as Python strings so the code zip sent to Dataproc carries it; `python -m ghostbusters.history.build_gold
--dump-sql sql/spark_gaps_and_islands.sql` writes the same text to the repo's sql/ folder (a test checks they match).

Input views registered by build_gold.py:
  obs       silver posting_obs, tracked boards only, + post_key and title_norm
  fetch     silver fetch_log, tracked boards only
  loc_map   (location_raw, country, region) -> state_code      (features.LocationMapper, distinct values only)
  title_map title -> job_family, seniority                     (features.TitleClassifier, distinct values only)
  jur       state_code -> pay_law_effective_date               (config/pay_laws.csv)
"""

STEPS: list[tuple[str, str]] = [
    ("board_ok", """
-- 1. Successful fetches per board (HTTP 200 and the body parsed). A fetch whose job count fell by more than 80%
--    from a previous count of at least 10 is a BOARD_WIPE: suspicious, left out of every comparison.
SELECT ats, slug, snapshot_id, snapshot_ts, n_jobs, prev_n_jobs,
       COALESCE(prev_n_jobs >= 10 AND n_jobs < 0.2 * prev_n_jobs, false) AS is_wipe
FROM (
  SELECT ats, slug, snapshot_id, snapshot_ts, n_jobs,
         LAG(n_jobs) OVER (PARTITION BY ats, slug ORDER BY snapshot_ts) AS prev_n_jobs
  FROM fetch
  WHERE http_status = 200 AND n_jobs IS NOT NULL
) t"""),

    ("board_seq", """
-- 2. Valid snapshots of each board, numbered 1..n_valid. Failed fetches have no seq, so they cannot close anything.
SELECT ats, slug, snapshot_id, snapshot_ts, n_jobs,
       ROW_NUMBER() OVER (PARTITION BY ats, slug ORDER BY snapshot_ts) AS seq,
       COUNT(*) OVER (PARTITION BY ats, slug) AS n_valid
FROM board_ok
WHERE NOT is_wipe"""),

    ("obs_seq", """
-- 3. Each observation gets its board's seq. Gaps-and-islands key: seq - row_number() is constant within a run
--    of consecutive valid snapshots. LAGs give the previous observation for DATE_RESET / CONTENT_CHANGED.
SELECT o.*, b.seq, b.n_valid,
       b.seq - ROW_NUMBER() OVER (PARTITION BY o.post_key ORDER BY b.seq) AS island,
       LAG(o.posted_at)    OVER (PARTITION BY o.post_key ORDER BY b.seq) AS prev_posted_at,
       LAG(o.content_sha1) OVER (PARTITION BY o.post_key ORDER BY b.seq) AS prev_sha1
FROM obs o
JOIN board_seq b ON o.ats = b.ats AND o.slug = b.slug AND o.snapshot_id = b.snapshot_id"""),

    ("islands", """
-- 4. Islands = maximal runs of consecutive valid snapshots in which the posting was listed.
SELECT post_key, ats, slug, island, MIN(seq) AS start_seq, MAX(seq) AS end_seq, MAX(n_valid) AS n_valid
FROM obs_seq
GROUP BY post_key, ats, slug, island"""),

    ("segments", """
-- 5. Listing segments: islands separated by exactly ONE missing valid snapshot are merged (flicker).
--    A gap of 2+ valid snapshots starts a new segment (the posting was CLOSED, then REOPENED).
SELECT post_key, ats, slug, seg_no, MIN(start_seq) AS start_seq, MAX(end_seq) AS end_seq,
       MAX(n_valid) AS n_valid, COUNT(*) - 1 AS n_flickers
FROM (
  SELECT *, SUM(CASE WHEN prev_end IS NULL OR start_seq - prev_end - 1 >= 2 THEN 1 ELSE 0 END)
              OVER (PARTITION BY post_key ORDER BY start_seq ROWS UNBOUNDED PRECEDING) AS seg_no
  FROM (SELECT *, LAG(end_seq) OVER (PARTITION BY post_key ORDER BY start_seq) AS prev_end FROM islands) a
) b
GROUP BY post_key, ats, slug, seg_no"""),

    ("seg_status", """
-- 6. Segment status. CLOSED needs at least 2 later valid snapshots without the posting; missing only from the
--    board's last valid snapshot = CLOSED_UNCONFIRMED (counts in no signal). close_ts = first valid snapshot
--    in which the posting was missing.
SELECT s.*, bs.snapshot_ts AS start_ts, be.snapshot_ts AS end_ts, bc.snapshot_ts AS close_ts,
       CASE WHEN s.end_seq = s.n_valid THEN 'OPEN'
            WHEN s.end_seq = s.n_valid - 1 THEN 'CLOSED_UNCONFIRMED'
            ELSE 'CLOSED' END AS seg_status
FROM segments s
JOIN board_seq bs ON bs.ats = s.ats AND bs.slug = s.slug AND bs.seq = s.start_seq
JOIN board_seq be ON be.ats = s.ats AND be.slug = s.slug AND be.seq = s.end_seq
LEFT JOIN board_seq bc ON bc.ats = s.ats AND bc.slug = s.slug AND bc.seq = s.end_seq + 1"""),

    ("events", """
-- 7. Events (plan 6.1).
SELECT post_key, ats, slug, 'OPENED' AS event_type, start_ts AS event_ts,
       CAST(NULL AS STRING) AS old_value, CAST(NULL AS STRING) AS new_value
FROM seg_status WHERE seg_no = 1 AND start_seq > 1
UNION ALL
SELECT post_key, ats, slug, 'CLOSED', close_ts, CAST(end_ts AS STRING), CAST(NULL AS STRING)
FROM seg_status WHERE seg_status = 'CLOSED'
UNION ALL
SELECT post_key, ats, slug, 'REOPENED', start_ts, CAST(NULL AS STRING), CAST(NULL AS STRING)
FROM seg_status WHERE seg_no > 1
UNION ALL
SELECT post_key, ats, slug, 'DATE_RESET', snapshot_ts, CAST(prev_posted_at AS STRING), CAST(posted_at AS STRING)
FROM obs_seq
WHERE ats IN ('greenhouse', 'ashby') AND prev_sha1 = content_sha1
  AND posted_at > prev_posted_at + INTERVAL 24 HOURS
UNION ALL
SELECT post_key, ats, slug, 'CONTENT_CHANGED', snapshot_ts, prev_sha1, content_sha1
FROM obs_seq WHERE prev_sha1 IS NOT NULL AND prev_sha1 <> content_sha1
UNION ALL
SELECT CAST(NULL AS STRING), ats, slug, 'BOARD_WIPE', snapshot_ts, CAST(prev_n_jobs AS STRING),
       CAST(n_jobs AS STRING)
FROM board_ok WHERE is_wipe"""),

    ("posting_agg", """
-- 8. One row per posting: first/last sighting and the latest values of the descriptive fields.
SELECT post_key, ats, slug, post_id,
       MIN(snapshot_ts) AS first_seen_ts, MAX(snapshot_ts) AS last_seen_ts, COUNT(*) AS n_obs,
       MIN(posted_at) AS first_posted_at, MAX_BY(posted_at, seq) AS last_posted_at,
       MAX_BY(job_id, seq) AS job_id, MAX_BY(company_name, seq) AS company_name,
       MAX_BY(title, seq) AS title, MAX_BY(title_norm, seq) AS title_norm,
       MAX_BY(location_raw, seq) AS location_raw, MAX_BY(country, seq) AS country,
       MAX_BY(region, seq) AS region, MAX_BY(url, seq) AS url,
       MIN_BY(content_sha1, seq) AS first_sha1, MIN_BY(content_len, seq) AS first_len,
       MAX_BY(content_sha1, seq) AS last_sha1, MAX_BY(content_len, seq) AS last_len,
       COALESCE(BOOL_OR(pay_struct_present), false) AS pay_struct_any,
       COALESCE(BOOL_OR(pay_regex_present), false) AS pay_regex_any,
       COALESCE(BOOL_OR(evergreen_regex), false) AS evergreen_any
FROM obs_seq
GROUP BY post_key, ats, slug, post_id"""),

    ("posting_base", """
-- 9. Final status = status of the last segment; event counts.
SELECT a.*, s.status, s.n_segments, s.n_flickers, s.present_at_start,
       CASE WHEN s.status = 'CLOSED' THEN s.last_close_ts END AS closed_ts,
       COALESCE(e.n_date_resets, 0) AS n_date_resets, COALESCE(e.n_content_changes, 0) AS n_content_changes
FROM posting_agg a
JOIN (SELECT post_key, MAX_BY(seg_status, seg_no) AS status, MAX_BY(close_ts, seg_no) AS last_close_ts,
             MIN_BY(start_seq, seg_no) = 1 AS present_at_start, MAX(seg_no) AS n_segments,
             SUM(n_flickers) AS n_flickers
      FROM seg_status GROUP BY post_key) s ON s.post_key = a.post_key
LEFT JOIN (SELECT post_key, SUM(CASE WHEN event_type = 'DATE_RESET' THEN 1 ELSE 0 END) AS n_date_resets,
                  SUM(CASE WHEN event_type = 'CONTENT_CHANGED' THEN 1 ELSE 0 END) AS n_content_changes
           FROM events WHERE post_key IS NOT NULL GROUP BY post_key) e ON e.post_key = a.post_key"""),

    ("repost_cand", """
-- 10. Repost candidates (plan 6.2, rule match). Same board; the old posting is confirmed CLOSED; the new one
--     was first seen after (old last seen - 6 h) and was not already listed at the start; same location_raw; and
--     (a) Greenhouse: same job_id, or (b) same title_norm and the same text (sha1) or text length within 5%.
--     Two equi-joins instead of one join with OR, so big boards do not produce a cross product.
SELECT o.post_key AS old_key, n.post_key AS new_key, n.first_seen_ts AS new_first_seen,
       o.last_seen_ts AS old_last_seen, 'job_id' AS rule
FROM posting_base o
JOIN posting_base n ON o.ats = n.ats AND o.slug = n.slug AND o.job_id = n.job_id
                   AND o.location_raw = n.location_raw AND o.post_key <> n.post_key
WHERE o.ats = 'greenhouse' AND o.status = 'CLOSED' AND NOT n.present_at_start
  AND n.first_seen_ts > o.last_seen_ts - INTERVAL 6 HOURS
UNION ALL
SELECT o.post_key, n.post_key, n.first_seen_ts, o.last_seen_ts, 'title_text'
FROM posting_base o
JOIN posting_base n ON o.ats = n.ats AND o.slug = n.slug AND o.title_norm = n.title_norm
                   AND o.location_raw = n.location_raw AND o.post_key <> n.post_key
WHERE o.status = 'CLOSED' AND NOT n.present_at_start
  AND n.first_seen_ts > o.last_seen_ts - INTERVAL 6 HOURS
  AND (o.last_sha1 = n.first_sha1
       OR ABS(n.first_len - o.last_len) <= 0.05 * GREATEST(o.last_len, n.first_len))"""),

    ("reposts", """
-- 11. One partner each way: an old posting keeps its earliest successor, a new posting its latest predecessor.
SELECT old_key, new_key, rule FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY new_key ORDER BY old_last_seen DESC, old_key) AS rn_new
  FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY old_key ORDER BY new_first_seen, new_key,
                                 CASE rule WHEN 'job_id' THEN 0 ELSE 1 END) AS rn_old
    FROM repost_cand
  ) a WHERE rn_old = 1
) b WHERE rn_new = 1"""),

    ("gold_fact_posting", """
-- 12. fact_posting (plan 5.5): features joined in, age and pay columns derived. age_days = last seen minus the
--     earliest observed posted_at (first sighting if the ATS gives no date), floored at 0.
SELECT p.post_key, CONCAT(p.ats, ':', p.slug) AS company_key,
       CONCAT(t.job_family, '|', t.seniority) AS role_key, l.state_code,
       TO_DATE(COALESCE(p.first_posted_at, p.first_seen_ts)) AS posted_date,
       p.first_seen_ts, p.last_seen_ts, p.closed_ts, p.status, p.present_at_start, p.n_obs,
       ROUND(GREATEST(0, UNIX_TIMESTAMP(p.last_seen_ts)
                         - UNIX_TIMESTAMP(COALESCE(p.first_posted_at, p.first_seen_ts))) / 86400.0, 2) AS age_days,
       (UNIX_TIMESTAMP(p.last_seen_ts) - UNIX_TIMESTAMP(COALESCE(p.first_posted_at, p.first_seen_ts)))
             >= 90 * 86400 AS stale_90,
       p.n_date_resets, p.n_content_changes,
       (p.pay_struct_any OR p.pay_regex_any) AS pay_present,
       CASE WHEN l.state_code IS NULL THEN NULL
            WHEN j.pay_law_effective_date IS NOT NULL
                 AND TO_DATE(COALESCE(p.first_posted_at, p.first_seen_ts)) >= j.pay_law_effective_date THEN true
            ELSE false END AS pay_required,
       r_old.new_key IS NOT NULL AS reposted, r_new.old_key AS repost_of,
       p.job_id, p.title, p.title_norm, p.location_raw, p.url,
       p.ats, p.slug, p.post_id, p.company_name, p.country, p.region, t.job_family, t.seniority,
       p.first_posted_at, p.last_posted_at, p.pay_struct_any, p.pay_regex_any, p.evergreen_any,
       p.n_segments, p.n_flickers, p.first_len, p.last_len,
       CASE WHEN p.first_posted_at IS NULL THEN 'first_seen' ELSE 'posted_at' END AS age_source
FROM posting_base p
LEFT JOIN loc_map l ON l.location_raw <=> p.location_raw AND l.country <=> p.country AND l.region <=> p.region
LEFT JOIN title_map t ON t.title <=> p.title
LEFT JOIN jur j ON j.state_code = l.state_code
LEFT JOIN reposts r_old ON r_old.old_key = p.post_key
LEFT JOIN reposts r_new ON r_new.new_key = p.post_key"""),

    ("gold_fact_event", """
-- 13. fact_event (plan 5.5).
SELECT post_key, CONCAT(ats, ':', slug) AS company_key, event_type, event_ts, TO_DATE(event_ts) AS event_date,
       old_value, new_value
FROM events"""),
]


def full_sql() -> str:
    head = ("-- Ghost Slayer WP4: gaps-and-islands lifecycle events and the gold star schema (Spark SQL).\n"
            "-- Generated from src/ghostbusters/history/gold_sql.py; run by build_gold.py. Do not edit by hand.\n")
    body = "\n\n".join(f"CREATE OR REPLACE TEMP VIEW {name} AS{sql};" for name, sql in STEPS)
    return head + "\n" + body + "\n"

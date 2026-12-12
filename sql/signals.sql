-- Ghost Slayer WP7: per-company signals S1 / S2 / S3 / S5 (DuckDB, plan 6.3).
-- Input views (registered by src/ghostbusters/scoring/run_scoring.py): fact_posting, dim_company, board_exclusions.
-- ${MIN_N} etc. are replaced by run_scoring.py (defaults from the plan: 20 / 5 / 20 / 10, smoothing k = 10).

-- 1. Postings that may count: boards still listing (not GONE = 404, not EMPTIED = fell to < 20% of peak)
--    and not on the manual exclusion list (job aggregators / staffing boards, config/board_exclusions.csv).
CREATE OR REPLACE TABLE scorable_posting AS
SELECT p.*
FROM fact_posting p
JOIN dim_company c USING (company_key)
WHERE c.board_status NOT IN ('GONE', 'EMPTIED')
  AND p.company_key NOT IN (SELECT company_key FROM board_exclusions);

-- 2. p0 = population rate of each signal (prior for the smoothing (x + k*p0) / (n + k)).
CREATE OR REPLACE TABLE signal_p0 AS
SELECT AVG(CASE WHEN COALESCE(stale_90, false) THEN 1.0 ELSE 0 END)                         AS p0_s1,
       AVG(CASE WHEN status = 'CLOSED' THEN CASE WHEN reposted THEN 1.0 ELSE 0 END END)    AS p0_s2,
       AVG(CASE WHEN ats IN ('greenhouse', 'ashby') AND n_obs >= ${S3_MIN_OBS}
                THEN CASE WHEN n_date_resets > 0 THEN 1.0 ELSE 0 END END)                  AS p0_s3,
       AVG(CASE WHEN pay_required THEN CASE WHEN pay_present THEN 0 ELSE 1.0 END END)      AS p0_s5
FROM scorable_posting;

-- 3. Counts per company, then raw and smoothed rates. A signal is NULL when its denominator is too small.
CREATE OR REPLACE TABLE signals AS
WITH agg AS (
    SELECT company_key, ats,
           COUNT(*)                                                                 AS n_postings,
           COUNT(*) FILTER (WHERE status = 'OPEN')                                  AS n_open,
           COUNT(*) FILTER (WHERE COALESCE(stale_90, false))                        AS s1_x,
           COUNT(*) FILTER (WHERE status = 'CLOSED')                                AS s2_n,
           COUNT(*) FILTER (WHERE status = 'CLOSED' AND reposted)                   AS s2_x,
           COUNT(*) FILTER (WHERE ats IN ('greenhouse', 'ashby') AND n_obs >= ${S3_MIN_OBS})                       AS s3_n,
           COUNT(*) FILTER (WHERE ats IN ('greenhouse', 'ashby') AND n_obs >= ${S3_MIN_OBS} AND n_date_resets > 0) AS s3_x,
           COUNT(*) FILTER (WHERE pay_required)                                     AS s5_n,
           COUNT(*) FILTER (WHERE pay_required AND NOT COALESCE(pay_present, false)) AS s5_x
    FROM scorable_posting
    GROUP BY company_key, ats
)
SELECT a.*,
       a.s1_x / a.n_postings::DOUBLE                                                 AS s1_raw,
       (a.s1_x + ${K} * p.p0_s1) / (a.n_postings + ${K})                             AS s1,
       CASE WHEN a.s2_n >= ${S2_MIN} THEN a.s2_x / a.s2_n::DOUBLE END                AS s2_raw,
       CASE WHEN a.s2_n >= ${S2_MIN} THEN (a.s2_x + ${K} * p.p0_s2) / (a.s2_n + ${K}) END AS s2,
       CASE WHEN a.s3_n >= ${S3_MIN} THEN a.s3_x / a.s3_n::DOUBLE END                AS s3_raw,
       CASE WHEN a.s3_n >= ${S3_MIN} THEN (a.s3_x + ${K} * p.p0_s3) / (a.s3_n + ${K}) END AS s3,
       CASE WHEN a.s5_n >= ${S5_MIN} THEN a.s5_x / a.s5_n::DOUBLE END                AS s5_raw,
       CASE WHEN a.s5_n >= ${S5_MIN} THEN (a.s5_x + ${K} * p.p0_s5) / (a.s5_n + ${K}) END AS s5,
       -- Wilson 95% interval of the raw S1 share (plan 6.4 item 4)
       (a.s1_x / a.n_postings::DOUBLE + 1.9208 / a.n_postings
          - 1.96 * SQRT((a.s1_x / a.n_postings::DOUBLE) * (1 - a.s1_x / a.n_postings::DOUBLE) / a.n_postings
                        + 0.9604 / (a.n_postings::DOUBLE * a.n_postings)))
          / (1 + 3.8416 / a.n_postings)                                              AS s1_wilson_lo,
       (a.s1_x / a.n_postings::DOUBLE + 1.9208 / a.n_postings
          + 1.96 * SQRT((a.s1_x / a.n_postings::DOUBLE) * (1 - a.s1_x / a.n_postings::DOUBLE) / a.n_postings
                        + 0.9604 / (a.n_postings::DOUBLE * a.n_postings)))
          / (1 + 3.8416 / a.n_postings)                                              AS s1_wilson_hi
FROM agg a CROSS JOIN signal_p0 p
WHERE a.n_postings >= ${MIN_N};

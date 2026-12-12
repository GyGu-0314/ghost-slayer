-- Ghost Slayer WP7: G3 gate, percentiles and the Ghost Index (DuckDB, plan 6.4). Runs after signals.sql.

-- 1. G3 gate (plan 6.4 item 7): a signal enters GI only if >= ${G3_DEFINED} companies have it defined and
--    >= ${G3_NONZERO} of them have a non-zero raw value. S1 is always in (GI needs S1).
CREATE OR REPLACE TABLE signal_coverage AS
SELECT signal, n_defined, n_nonzero,
       signal = 'S1' OR (n_defined >= ${G3_DEFINED} AND n_nonzero >= ${G3_NONZERO}) AS in_gi
FROM (
    SELECT 'S1' AS signal, COUNT(s1) AS n_defined, COUNT(*) FILTER (WHERE s1_x > 0) AS n_nonzero FROM signals
    UNION ALL SELECT 'S2', COUNT(s2), COUNT(*) FILTER (WHERE s2 IS NOT NULL AND s2_x > 0) FROM signals
    UNION ALL SELECT 'S3', COUNT(s3), COUNT(*) FILTER (WHERE s3 IS NOT NULL AND s3_x > 0) FROM signals
    UNION ALL SELECT 'S5', COUNT(s5), COUNT(*) FILTER (WHERE s5 IS NOT NULL AND s5_x > 0) FROM signals
);

-- 2. Percentiles 0-1 of the smoothed rates: S1 and S3 within each ATS (date fields differ by ATS), S2 and S5
--    across all companies. Only companies where the signal is defined are ranked.
CREATE OR REPLACE TABLE signal_pct AS
SELECT *,
       PERCENT_RANK() OVER (PARTITION BY ats ORDER BY s1) AS p1,
       CASE WHEN s2 IS NOT NULL THEN PERCENT_RANK() OVER (PARTITION BY s2 IS NULL ORDER BY s2) END AS p2,
       CASE WHEN s3 IS NOT NULL THEN PERCENT_RANK() OVER (PARTITION BY ats, s3 IS NULL ORDER BY s3) END AS p3,
       CASE WHEN s5 IS NOT NULL THEN PERCENT_RANK() OVER (PARTITION BY s5 IS NULL ORDER BY s5) END AS p5
FROM signals;

-- 3. GI = 100 x equal-weight mean of the defined percentiles of the signals that passed G3; tiers.
CREATE OR REPLACE TABLE scores AS
WITH g AS (
    SELECT MAX(CASE WHEN signal = 'S2' AND in_gi THEN 1 ELSE 0 END) AS i2,
           MAX(CASE WHEN signal = 'S3' AND in_gi THEN 1 ELSE 0 END) AS i3,
           MAX(CASE WHEN signal = 'S5' AND in_gi THEN 1 ELSE 0 END) AS i5
    FROM signal_coverage
), w AS (
    SELECT s.*,
           1 + (CASE WHEN p2 IS NOT NULL THEN i2 ELSE 0 END)
             + (CASE WHEN p3 IS NOT NULL THEN i3 ELSE 0 END)
             + (CASE WHEN p5 IS NOT NULL THEN i5 ELSE 0 END) AS n_signals,
           p1 + COALESCE(p2, 0) * i2 + COALESCE(p3, 0) * i3 + COALESCE(p5, 0) * i5 AS p_sum
    FROM signal_pct s CROSS JOIN g
)
SELECT w.* EXCLUDE (p_sum),
       ROUND(100 * p_sum / n_signals, 1) AS gi,
       CASE WHEN ROUND(100 * p_sum / n_signals) <= 33 THEN 'Alive'
            WHEN ROUND(100 * p_sum / n_signals) <= 66 THEN 'Haunted'
            ELSE 'Ghost Town' END AS tier,
       n_signals = 1 AS only_s1
FROM w;

-- 4. Leaderboards (plan 6.4 item 5): companies with >= ${BOARD_MIN_N} postings and >= ${BOARD_MIN_SIGNALS} defined
--    signals in GI, top ${BOARD_TOP} each way (comparison of 1 vs 2 signals: docs/evidence/leaderboard_compare.csv).
CREATE OR REPLACE TABLE leaderboard AS
SELECT * FROM (
    SELECT 'shame' AS board, ROW_NUMBER() OVER (ORDER BY gi DESC, s1 DESC, company_key) AS rank, *
    FROM scores WHERE n_postings >= ${BOARD_MIN_N} AND n_signals >= ${BOARD_MIN_SIGNALS}
) WHERE rank <= ${BOARD_TOP}
UNION ALL
SELECT * FROM (
    SELECT 'good' AS board, ROW_NUMBER() OVER (ORDER BY gi ASC, s1 ASC, company_key) AS rank, *
    FROM scores WHERE n_postings >= ${BOARD_MIN_N} AND n_signals >= ${BOARD_MIN_SIGNALS}
) WHERE rank <= ${BOARD_TOP};

-- 5. GI distribution in 5-point bins (for the slide chart).
CREATE OR REPLACE TABLE gi_distribution AS
SELECT LEAST(FLOOR(gi / 5) * 5, 95)::INT AS bin_lo, LEAST(FLOOR(gi / 5) * 5, 95)::INT + 5 AS bin_hi,
       COUNT(*) AS n_companies,
       COUNT(*) FILTER (WHERE n_postings >= ${BOARD_MIN_N}) AS n_companies_50plus
FROM scores GROUP BY 1, 2 ORDER BY 1;

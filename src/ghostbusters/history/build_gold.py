"""WP4: silver -> gold star schema (plan 5.5) with lifecycle events (plan 6.1) and features (plan 6.2).

Full recompute every run; the seven tables under $ROOT/gold/ are overwritten:
  fact_posting, fact_event, fact_snapshot, dim_company, dim_role, dim_jurisdiction, dim_date
Only boards in the tracked list (registry/active_boards.csv) are kept: the four 2026-11-11 snapshots crawled
all 15,862 seed boards, and untracked boards would look like postings that closed after 4 observations.

The event logic is Spark SQL (gold_sql.py; same text in sql/spark_gaps_and_islands.sql). Location -> state and
title -> role are computed in Python on the distinct values only (features.py) and broadcast-joined back.

  local : python -m ghostbusters.history.build_gold --root <copy of sample_data with silver/>
  cloud : gcloud dataproc jobs submit pyspark gs://$BUCKET/code/build_gold.py --py-files gs://$BUCKET/code/ghostbusters.zip
            -- --root gs://$BUCKET --config-dir gs://$BUCKET/code/config          (see infra/14_build_gold.ps1)
  dump  : python -m ghostbusters.history.build_gold --dump-sql sql/spark_gaps_and_islands.sql
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ghostbusters.history import features as FT
from ghostbusters.history import gold_sql

TABLES = ["fact_posting", "fact_event", "fact_snapshot", "dim_company", "dim_role", "dim_jurisdiction", "dim_date"]
_HERE = Path(__file__).resolve()
REPO_CONFIG = _HERE.parents[3] / "config" if len(_HERE.parents) > 3 else Path("config")


# ---------------------------------------------------------------- small file helpers (local path or gs://)

def read_text(spark: SparkSession, path: str) -> str:
    if not path.startswith("gs://") and os.path.exists(path):
        return Path(path).read_text(encoding="utf-8")
    rows = spark.read.text(path, wholetext=True).collect()
    if not rows:
        raise FileNotFoundError(path)
    return rows[0].value


def write(df: DataFrame, root: str, name: str, n_files: int = 1) -> None:
    df.coalesce(n_files).write.mode("overwrite").parquet(f"{root}/gold/{name}")


# ---------------------------------------------------------------- inputs

def load_inputs(spark: SparkSession, root: str, registry: str) -> tuple[DataFrame, DataFrame]:
    rows = [(r["ats"].strip(), r["slug"].strip()) for r in FT.read_csv_text(read_text(spark, registry))]
    reg = spark.createDataFrame(rows, "ats string, slug string").dropDuplicates()
    reg = F.broadcast(reg)
    obs = spark.read.parquet(f"{root}/silver/posting_obs").drop("batch_id").join(reg, ["ats", "slug"])
    fetch = spark.read.parquet(f"{root}/silver/fetch_log").drop("batch_id").join(reg, ["ats", "slug"])
    obs = (obs.withColumn("post_key", F.concat_ws(":", "ats", "slug", "post_id"))
              .withColumn("title_norm",
                          F.nullif(F.trim(F.regexp_replace(F.lower("title"), "[^0-9a-z]+", " ")), F.lit("")))
              .dropDuplicates(["post_key", "snapshot_id"]))
    fetch = fetch.dropDuplicates(["ats", "slug", "snapshot_id"])
    return obs, fetch


def jurisdiction_rows(pay_laws: list[dict]) -> list[tuple]:
    laws = {r["state_code"].strip().upper(): r for r in pay_laws if r.get("state_code")}
    rows = []
    for country, table in (("US", FT.US_STATES), ("CA", FT.CA_PROVINCES)):
        for code, name in sorted(table.items()):
            law = laws.get(code, {})
            eff = (law.get("pay_law_effective_date") or "").strip() or None
            thr = (law.get("employer_threshold") or "").strip()
            rows.append((code, name, country, eff, int(thr) if thr else None,
                         (law.get("law") or "").strip() or None, (law.get("source_url") or "").strip() or None))
    return rows


JUR_SCHEMA = ("state_code string, name string, country string, pay_law_effective_date string, "
              "employer_threshold int, law string, source_url string")


# ---------------------------------------------------------------- build

def build(spark: SparkSession, root: str, config_dir: str, registry: str | None = None) -> dict:
    t0 = time.time()
    registry = registry or f"{root}/registry/active_boards.csv"
    obs, fetch = load_inputs(spark, root, registry)
    obs.createOrReplaceTempView("obs")
    fetch.createOrReplaceTempView("fetch")

    # small lookup tables computed on the driver from distinct values
    mapper = FT.LocationMapper(FT.read_csv_text(read_text(spark, f"{config_dir}/city_to_state.csv")))
    classify = FT.TitleClassifier(FT.parse_rules(read_text(spark, f"{config_dir}/title_rules.yaml")))
    pay_laws = FT.read_csv_text(read_text(spark, f"{config_dir}/pay_laws.csv"))

    locs = obs.select("location_raw", "country", "region").distinct().collect()
    loc_rows = [(r.location_raw, r.country, r.region, mapper(r.location_raw, r.country, r.region)) for r in locs]
    spark.createDataFrame(loc_rows, "location_raw string, country string, region string, state_code string") \
        .hint("broadcast").createOrReplaceTempView("loc_map")
    titles = [r.title for r in obs.select("title").distinct().collect()]
    spark.createDataFrame([(t, *classify(t)) for t in titles], "title string, job_family string, seniority string") \
        .hint("broadcast").createOrReplaceTempView("title_map")
    jur = spark.createDataFrame(jurisdiction_rows(pay_laws), JUR_SCHEMA) \
        .withColumn("pay_law_effective_date", F.to_date("pay_law_effective_date"))
    jur.createOrReplaceTempView("jur")
    t_lookup = time.time()

    for name, sql in gold_sql.STEPS:
        spark.sql(f"CREATE OR REPLACE TEMP VIEW {name} AS {sql}")

    fact_posting = spark.table("gold_fact_posting").cache()
    write(fact_posting, root, "fact_posting", 4)
    write(spark.table("gold_fact_event"), root, "fact_event", 2)

    fact_snapshot = spark.sql("""
        SELECT f.snapshot_id, f.snapshot_ts, f.ats,
               SUM(CASE WHEN f.http_status = 200 AND f.n_jobs IS NOT NULL THEN 1 ELSE 0 END) AS n_boards_ok,
               SUM(CASE WHEN f.http_status = 200 AND f.n_jobs IS NOT NULL THEN 0 ELSE 1 END) AS n_boards_fail,
               SUM(CASE WHEN b.is_wipe THEN 1 ELSE 0 END) AS n_boards_wipe,
               SUM(CASE WHEN f.http_status = 200 THEN f.n_jobs ELSE 0 END) AS n_postings,
               SUM(f.bytes) AS bytes
        FROM fetch f
        LEFT JOIN board_ok b ON b.ats = f.ats AND b.slug = f.slug AND b.snapshot_id = f.snapshot_id
        GROUP BY f.snapshot_id, f.snapshot_ts, f.ats""")
    write(fact_snapshot, root, "fact_snapshot")

    dim_company = spark.sql("""
        SELECT CONCAT(f.ats, ':', f.slug) AS company_key, f.ats, f.slug,
               COALESCE(p.company_name, f.slug) AS company_name, COALESCE(p.n_postings, 0) AS n_postings,
               COALESCE(s.n_valid, 0) AS n_valid_snapshots, s.first_ok_ts, s.last_ok_ts,
               COALESCE(w.n_wipes, 0) AS n_wipes, f.last_http_status,
               s.max_n_jobs, s.last_n_jobs,
               CASE WHEN f.last_http_status = 404 THEN 'GONE'
                    WHEN s.max_n_jobs >= 10 AND s.last_n_jobs < 0.2 * s.max_n_jobs THEN 'EMPTIED'
                    WHEN f.last_ok THEN 'ACTIVE' ELSE 'FAILING' END AS board_status
        FROM (SELECT ats, slug, MAX_BY(http_status, snapshot_ts) AS last_http_status,
                     MAX_BY(http_status = 200 AND n_jobs IS NOT NULL, snapshot_ts) AS last_ok
              FROM fetch GROUP BY ats, slug) f
        LEFT JOIN (SELECT ats, slug, SUM(CASE WHEN is_wipe THEN 0 ELSE 1 END) AS n_valid,
                          MIN(CASE WHEN NOT is_wipe THEN snapshot_ts END) AS first_ok_ts,
                          MAX(CASE WHEN NOT is_wipe THEN snapshot_ts END) AS last_ok_ts, MAX(n_jobs) AS max_n_jobs,
                          MAX_BY(n_jobs, snapshot_ts) AS last_n_jobs FROM board_ok GROUP BY ats, slug) s
               ON s.ats = f.ats AND s.slug = f.slug
        -- EMPTIED (user decision 2026-11-16): the board's latest successful count is < 20% of its peak, e.g. an
        -- employer that moved to another ATS. Like GONE (404), such boards are left out of every signal.
        LEFT JOIN (SELECT ats, slug, SUM(CASE WHEN is_wipe THEN 1 ELSE 0 END) AS n_wipes
                   FROM board_ok GROUP BY ats, slug) w ON w.ats = f.ats AND w.slug = f.slug
        LEFT JOIN (SELECT ats, slug, COUNT(*) AS n_postings, MODE(company_name) AS company_name
                   FROM gold_fact_posting GROUP BY ats, slug) p ON p.ats = f.ats AND p.slug = f.slug""")
    write(dim_company, root, "dim_company")

    roles = [(f"{fam}|{sen}", fam, sen) for fam in FT.TitleClassifier.FAMILIES for sen in FT.TitleClassifier.SENIORITY]
    write(spark.createDataFrame(roles, "role_key string, job_family string, seniority string"), root, "dim_role")
    write(jur, root, "dim_jurisdiction")

    lo, hi = spark.sql("""SELECT GREATEST(MIN(posted_date), DATE'2000-01-01'),
                                 GREATEST(MAX(TO_DATE(last_seen_ts)), MAX(posted_date))
                          FROM gold_fact_posting""").first()
    dim_date = (spark.sql(f"SELECT EXPLODE(SEQUENCE(DATE'{lo}', DATE'{hi}', INTERVAL 1 DAY)) AS date")
                .select("date", F.year("date").alias("year"), F.weekofyear("date").alias("week"),
                        F.date_format("date", "yyyy-MM").alias("month"),
                        F.date_format("date", "E").alias("dow"),
                        F.dayofweek("date").alias("dow_num"))) if lo else \
        spark.createDataFrame([], "date date, year int, week int, month string, dow string, dow_num int")
    write(dim_date, root, "dim_date")

    # summary (also the DoD check: post_key unique)
    g = spark.read.parquet(f"{root}/gold/fact_posting")
    n_post, n_keys = g.count(), g.select("post_key").distinct().count()
    ev = {r["event_type"]: r["count"] for r in
          spark.read.parquet(f"{root}/gold/fact_event").groupBy("event_type").count().collect()}
    st = {r["status"]: r["count"] for r in g.groupBy("status").count().collect()}
    summary = {
        "run_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "n_postings": n_post, "post_key_unique": n_post == n_keys, "status": st, "events": ev,
        "n_boards": spark.read.parquet(f"{root}/gold/dim_company").count(),
        "n_snapshots": spark.read.parquet(f"{root}/gold/fact_snapshot").select("snapshot_id").distinct().count(),
        "state_code_fill": g.where("state_code IS NOT NULL").count(),
        "pay_required_true": g.where("pay_required").count(),
        "reposted": g.where("reposted").count(),
        "stale_90": g.where("stale_90").count(),
        "seconds_lookups": round(t_lookup - t0, 1), "seconds_total": round(time.time() - t0, 1),
        "n_distinct_locations": len(loc_rows), "n_distinct_titles": len(titles),
    }
    fact_posting.unpersist()
    spark.createDataFrame([(json.dumps(summary),)], "value string").coalesce(1) \
        .write.mode("overwrite").text(f"{root}/reports/gold_summary")
    print("[build_gold] " + json.dumps(summary, indent=1), flush=True)
    if not summary["post_key_unique"]:
        raise SystemExit("[build_gold] FAILED: fact_posting.post_key is not unique")
    return summary


def build_spark(local: bool) -> SparkSession:
    b = SparkSession.builder.appName("ghost-build-gold")
    if local:
        b = b.master("local[*]").config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
    else:
        b = b.config("spark.sql.shuffle.partitions", "48")
    return (b.config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.adaptive.enabled", "true")
            .getOrCreate())


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--root", help="gs://bucket or a local directory that has silver/")
    ap.add_argument("--config-dir", default=str(REPO_CONFIG),
                    help="folder with city_to_state.csv, title_rules.yaml, pay_laws.csv (default: repo config/)")
    ap.add_argument("--registry", help="tracked boards CSV (default: $ROOT/registry/active_boards.csv)")
    ap.add_argument("--dump-sql", metavar="PATH", help="write the Spark SQL to PATH and exit")
    a = ap.parse_args(argv)
    if a.dump_sql:
        Path(a.dump_sql).parent.mkdir(parents=True, exist_ok=True)
        Path(a.dump_sql).write_text(gold_sql.full_sql(), encoding="utf-8", newline="\n")
        print(f"wrote {a.dump_sql}")
        return
    if not a.root:
        ap.error("--root is required")
    root = a.root.rstrip("/") if a.root.startswith("gs://") else os.path.abspath(a.root)
    spark = build_spark(not root.startswith("gs://"))
    spark.sparkContext.setLogLevel("WARN")
    build(spark, root, a.config_dir.rstrip("/"), a.registry)
    spark.stop()


if __name__ == "__main__":
    main()

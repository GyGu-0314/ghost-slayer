"""WP3 DoD checks on silver (Spark). Prints three tables and saves them as CSV under $ROOT/reports/silver_checks/.

  1. C3 row counts: per snapshot x ATS, collector n_jobs_total (_SUMMARY.json) vs posting_obs rows (pass: <= 0.5%)
  2. Field fill rates per ATS (DoD: posted_at non-null > 95% for every ATS)
  3. Integrity: duplicate keys and fetch rows whose wrapper did not parse (all should be 0)

  python -m ghostbusters.streaming.check_silver --root <dir or gs://bucket>
"""

from __future__ import annotations

import argparse
import json
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

C3_TOL_PCT = 0.5
POSTED_AT_MIN_PCT = 95.0


def read_summaries(spark: SparkSession, root: str) -> DataFrame:
    """Collector-side counts from raw/*/*/_SUMMARY.json (independent of the Spark parse).

    Read on the driver through the Hadoop FileSystem API: Spark's file readers skip names starting with "_".
    """
    jvm = spark.sparkContext._jvm
    pattern = jvm.org.apache.hadoop.fs.Path(f"{root}/raw/*/*/_SUMMARY.json")
    hfs = pattern.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    rows = []
    for st in hfs.globStatus(pattern) or []:
        stream = hfs.open(st.getPath())
        try:
            d = json.loads(jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
        finally:
            stream.close()
        rows.append((d["snapshot_id"], d["ats"], int(d.get("n_rows_written") or 0), int(d.get("n_jobs_total") or 0)))
    return spark.createDataFrame(rows, "snapshot_id string, ats string, summary_boards long, raw_n_jobs long")


def row_counts(obs: DataFrame, fl: DataFrame, summaries: DataFrame | None = None) -> DataFrame:
    """C3. raw_n_jobs comes from _SUMMARY.json when given (so a row Spark failed to parse still counts on the
    raw side), else from fetch_log."""
    fetch = (fl.groupBy("snapshot_id", "ats")
             .agg(F.count("*").alias("boards"), F.sum(F.col("n_jobs").isNotNull().cast("int")).alias("boards_ok"),
                  F.coalesce(F.sum("n_jobs"), F.lit(0)).alias("fetch_n_jobs")))
    if summaries is None:
        raw = fetch.withColumn("raw_n_jobs", F.col("fetch_n_jobs"))
    else:   # only snapshots the stream has reached; a snapshot still being collected is checked next run
        seen = fl.where("snapshot_id is not null").select("snapshot_id").distinct()
        raw = (summaries.join(seen, "snapshot_id", "left_semi").join(fetch, ["snapshot_id", "ats"], "full")
               .withColumn("summary_missing", F.col("summary_boards").isNull())
               # no _SUMMARY.json yet (collector still writing): fall back to fetch_log, flagged
               .withColumn("raw_n_jobs", F.coalesce("raw_n_jobs", "fetch_n_jobs")))
    silver = obs.groupBy("snapshot_id", "ats").agg(F.count("*").alias("posting_obs_rows"))
    j = raw.join(silver, ["snapshot_id", "ats"], "full").fillna(0, ["raw_n_jobs", "posting_obs_rows"])
    diff = F.col("posting_obs_rows") - F.col("raw_n_jobs")
    pct = F.when(F.col("raw_n_jobs") > 0, F.round(100 * F.abs(diff) / F.col("raw_n_jobs"), 3)).otherwise(
        F.when(diff == 0, F.lit(0.0)).otherwise(F.lit(100.0)))
    return (j.withColumn("diff", diff).withColumn("diff_pct", pct)
            .withColumn("pass", F.col("diff_pct") <= C3_TOL_PCT).orderBy("snapshot_id", "ats"))


def fill_rates(obs: DataFrame) -> DataFrame:
    def pct(cond):
        return F.round(100 * F.avg(cond.cast("double")), 2)
    return (obs.groupBy("ats").agg(
        F.count("*").alias("rows"),
        F.countDistinct("slug", "post_id").alias("distinct_postings"),
        pct(F.col("posted_at").isNotNull()).alias("posted_at_pct"),
        pct(F.col("title").isNotNull()).alias("title_pct"),
        pct(F.col("location_raw").isNotNull()).alias("location_pct"),
        pct(F.col("country").isNotNull()).alias("country_pct"),
        pct(F.col("region").isNotNull()).alias("region_pct"),
        pct(F.col("url").isNotNull()).alias("url_pct"),
        pct(F.col("content_len") > 0).alias("text_pct"),
        pct(F.col("pay_struct_present")).alias("pay_struct_pct"),
        pct(F.col("pay_regex_present")).alias("pay_regex_pct"),
        pct(F.col("evergreen_regex")).alias("evergreen_pct"),
        F.round(F.expr("percentile_approx(content_len, 0.5)"), 0).alias("median_text_len"),
    ).orderBy("ats"))


def duplicates(obs: DataFrame, fl: DataFrame) -> DataFrame:
    """Integrity: duplicate keys (double processing) and fetch rows whose wrapper did not parse (null keys)."""
    d_obs = obs.groupBy("snapshot_id", "ats", "slug", "post_id").count().where("count > 1").count()
    d_fl = fl.groupBy("snapshot_id", "ats", "slug").count().where("count > 1").count()
    unparsed = fl.where("snapshot_id is null or ats is null or slug is null").count()
    spark = obs.sparkSession
    return spark.createDataFrame([("posting_obs duplicate keys", d_obs), ("fetch_log duplicate keys", d_fl),
                                  ("fetch_log unparsed rows", unparsed)], "check string, n long")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", required=True)
    a = ap.parse_args(argv)
    root = a.root.rstrip("/") if a.root.startswith("gs://") else os.path.abspath(a.root)
    b = SparkSession.builder.appName("ghost-check-silver").config("spark.sql.session.timeZone", "UTC")
    if not root.startswith("gs://"):
        b = b.master("local[*]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    obs = spark.read.parquet(f"{root}/silver/posting_obs")
    fl = spark.read.parquet(f"{root}/silver/fetch_log")
    out = f"{root}/reports/silver_checks"

    rc = row_counts(obs, fl, read_summaries(spark, root)).cache()
    fr = fill_rates(obs).cache()
    du = duplicates(obs, fl).cache()
    for name, df in (("c3_row_counts", rc), ("field_rates", fr), ("duplicates", du)):
        df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out}/{name}")

    n_snap = rc.select("snapshot_id").distinct().count()
    print(f"\n== C3 row counts ({n_snap} snapshots; showing failures first)")
    rc.orderBy(F.col("pass"), "snapshot_id", "ats").show(200, truncate=False)
    print("== field fill rates (%)")
    fr.show(truncate=False)
    print("== integrity")
    du.show(truncate=False)

    c3_fail = rc.where(~F.col("pass")).count()
    low = [r["ats"] for r in fr.collect() if (r["posted_at_pct"] or 0) <= POSTED_AT_MIN_PCT]
    dups = sum(r["n"] for r in du.collect())
    tot = rc.agg(F.sum("raw_n_jobs").alias("r"), F.sum("posting_obs_rows").alias("s")).first()
    print(f"totals: raw n_jobs {tot['r']}, posting_obs rows {tot['s']}")
    print(f"C3: {'PASS' if c3_fail == 0 else f'FAIL ({c3_fail} snapshot x ATS rows off by > {C3_TOL_PCT}%)'}")
    print(f"posted_at > {POSTED_AT_MIN_PCT}%: {'PASS' if not low else 'FAIL for ' + ', '.join(low)}")
    print(f"integrity: {'PASS' if dups == 0 else f'FAIL ({dups})'}")
    print(f"CSV saved under {out}/")
    spark.stop()


if __name__ == "__main__":
    main()

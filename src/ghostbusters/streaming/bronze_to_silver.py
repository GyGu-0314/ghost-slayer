"""WP3: Spark Structured Streaming, raw snapshots (bronze) -> silver Parquet (plan 5.4).

Reads every  $ROOT/raw/*/*/part-*.jsonl.gz  not seen before (file source + checkpoint), with
trigger(availableNow=True): process the backlog in batches of --max-files files (default 12), then stop.
Each batch writes three tables, overwriting  .../batch_id=<id>/  so a retried batch is idempotent:
  silver/posting_obs      one row per posting per snapshot
  silver/posting_content  content_sha1 -> cleaned text (deduplicated within the batch)
  silver/fetch_log        one row per board fetch, failures included
Run statistics (rows and seconds per batch) go to $ROOT/logs/bronze_to_silver/run=<ts>/.

Only Spark built-in functions are used (no Python UDFs), so the heavy work stays in the JVM.

  local : python -m ghostbusters.streaming.bronze_to_silver --root sample_data_copy
  cloud : gcloud dataproc jobs submit pyspark gs://$BUCKET/code/bronze_to_silver.py
            --py-files gs://$BUCKET/code/ghostbusters.zip -- --root gs://$BUCKET   (see infra/11_submit.ps1)
"""

from __future__ import annotations

import argparse
import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from ghostbusters.streaming import schemas as S

MAX_TEXT = 20_000
MAX_RAW_TEXT = 200_000          # cap the HTML before cleaning so regexes stay cheap
RAW_GLOB = "raw/*/*/part-*.jsonl.gz"
CONTENT_PARTITIONS = 8          # files per batch in silver/posting_content

DEFAULT_EVERGREEN = [
    "talent pool", "talent community", "talent network", "talent pipeline", "pipeline role",
    "pipeline position", "pipeline requisition", "evergreen", "always hiring", "always looking for",
    "future opportunities", "future openings", "future opening", "general application", "general interest",
    "open application", "expression of interest", "not currently hiring", "no current openings",
]

# ---------------------------------------------------------------- regexes (Java syntax, used via rlike)

_CUR = r"(?:US\$|CA\$|C\$|\$|USD\s?|CAD\s?)"
_NUM = r"\d+(?:[,.]\d+)*"
_NOT_MORE = r"(?!\d|[,.]\d|\s*(?:m\b|mm\b|bn?\b|million|billion))"   # not "$5-10M funding"
_UNIT = r"(?:\s?k\b)?(?:\s?/\s?(?:hr|hour|yr|year|annum))?"
_DASH = r"\s*(?:-|–|—|to)\s*"
PAY_REGEX = (
    r"(?i)(?:" + _CUR + _NUM + _UNIT + _DASH + _CUR + r"?" + _NUM + _NOT_MORE
    + r"|" + _NUM + r"\s?k?" + _DASH + _NUM + r"\s?k?\s?(?:USD|CAD)\b)"
)

_ENTITIES = [("&lt;", "<"), ("&gt;", ">"), ("&quot;", '"'), ("&#39;", "'"), ("&#x27;", "'"),
             ("&nbsp;", " "), ("&amp;", "&")]


def evergreen_regex(terms: list[str]) -> str:
    alts = [r"\s+".join(re.escape(w) for w in t.split()) for t in terms if t.strip()]
    return r"(?i)\b(?:" + "|".join(alts) + r")\b"


def load_terms(spark: SparkSession, path: str | None) -> list[str]:
    if path is None:
        local = Path(__file__).resolve().parents[3] / "config" / "evergreen_terms.txt"
        if not local.exists():
            return DEFAULT_EVERGREEN
        lines = local.read_text(encoding="utf-8").splitlines()
    else:
        lines = [r.value for r in spark.read.text(path).collect()]
    return [ln.strip() for ln in lines if ln.strip() and not ln.strip().startswith("#")]


# ---------------------------------------------------------------- column helpers

def _unescape(c: Column) -> Column:
    for a, b in _ENTITIES:
        c = F.replace(c, F.lit(a), F.lit(b))      # plain string replace, cheaper than regex
    return c


def clean_text(c: Column) -> Column:
    """HTML (possibly entity-escaped, as Greenhouse sends it) -> plain text, max 20,000 chars."""
    c = F.substring(F.coalesce(c, F.lit("")), 1, MAX_RAW_TEXT)
    c = _unescape(c)                                   # &lt;p&gt; -> <p>
    c = F.regexp_replace(c, r"(?s)<[^>]*>", " ")       # drop tags
    c = _unescape(c)                                   # entities that were inside the HTML
    c = F.regexp_replace(c, "[\\s ]+", " ")
    return F.substring(F.trim(c), 1, MAX_TEXT)


def snapshot_ts(c: Column) -> Column:
    return F.to_timestamp(c, "yyyyMMdd'T'HHmm'Z'")


def _blank_to_null(c: Column) -> Column:
    t = F.trim(c)
    return F.when(F.length(t) > 0, t)


# ---------------------------------------------------------------- transforms (pure, testable)

_BODY_KEY = ', "body": '          # the collector writes body last, with json.dumps default separators
_SENTINEL = "\u0001"               # cannot occur raw inside a json.dumps string (it would be \u0001)


def _lit_replace(c: Column, search: str, rep: str) -> Column:
    return F.replace(c, F.lit(search), F.lit(rep))


def decode_json_string(c: Column) -> Column:
    """Undo json.dumps string escaping (the body was stored as a JSON string inside the wrapper).

    `\\\\` is swapped for a sentinel first so that e.g. `\\\\n` (a literal backslash + n) is not read as a newline.
    Remaining `\\uXXXX` escapes can only be control characters (json.dumps ran with ensure_ascii=False), which
    are not valid raw inside JSON anyway, so they become spaces.
    """
    c = _lit_replace(c, "\\\\", _SENTINEL)
    for esc, ch in (('\\"', '"'), ("\\n", "\n"), ("\\r", "\r"), ("\\t", "\t"), ("\\/", "/"),
                    ("\\b", " "), ("\\f", " ")):
        c = _lit_replace(c, esc, ch)
    c = F.regexp_replace(c, r"\\u[0-9a-fA-F]{4}", " ")
    return _lit_replace(c, _SENTINEL, "\\")


# Jackson's default max string length is 20,000,000 chars; Spark 3.5 exposes it as the JSON option maxStringLen.
# The body (one JSON string inside the wrapper) reaches ~120M chars for the largest boards.
JSON_OPTS = {"maxStringLen": "1000000000"}


def _head(v: Column) -> Column:
    """Everything before the body, as a parsed struct (small: never near Jackson's limits)."""
    return F.from_json(F.concat(F.substring_index(v, _BODY_KEY, 1), F.lit("}")), S.WRAPPER_HEAD)


def ats_hint(v: Column) -> Column:
    """The ATS read from the first characters of the line, so filters run before any JSON parsing."""
    return F.regexp_extract(F.substring(v, 1, 120), r'"ats": "([a-z]+)"', 1)


def parse_head(lines: DataFrame) -> DataFrame:
    """Wrapper columns without the body (all fetch_log needs)."""
    return lines.select(_head(F.col("value")).alias("w")).select("w.*")


def parse_wrapper(lines: DataFrame) -> DataFrame:
    """Raw line -> wrapper columns + body + ats_hint.

    Fast path: from_json with maxStringLen raised. Fallback (only for rows the fast path leaves without a slug,
    e.g. a Spark build that ignores the option): parse the head alone and undo the body's JSON-string escaping
    with built-in string functions. CASE WHEN evaluates the fallback only for those rows.
    """
    v = F.col("value")
    has_body = v.contains(_BODY_KEY + '"') & v.endswith('"}')
    after = F.substring_index(v, _BODY_KEY + '"', -1)            # escaped body + closing "}
    escaped = after.substr(F.lit(1), F.length(after) - 2)
    h = _head(v)
    slow = F.struct(*[h.getField(f.name).alias(f.name) for f in S.WRAPPER_HEAD.fields],
                    F.when(has_body, decode_json_string(escaped)).alias("body"))
    step1 = lines.select("value", ats_hint(v).alias("ats_hint"), has_body.alias("has_body"),
                         F.from_json(v, S.WRAPPER, JSON_OPTS).alias("fast"))
    # with enablePartialResults a too-long body comes back as body = null next to a valid slug, so test the body
    fast_ok = F.col("fast.slug").isNotNull() & (F.col("fast.body").isNotNull() | ~F.col("has_body"))
    w = F.when(fast_ok, F.col("fast")).otherwise(slow)
    return step1.select("ats_hint", w.alias("w")).select("ats_hint", "w.*")


def _jobs(w: DataFrame, ats: str, body_schema) -> DataFrame:
    b = w.where((F.col("ats_hint") == ats) & (F.col("ats") == ats) & F.col("body").isNotNull())
    parsed = F.from_json("body", body_schema, JSON_OPTS)
    arr = parsed if ats == "lever" else parsed.getField("jobs")
    return b.select("snapshot_id", "ats", "slug", F.explode(arr).alias("j"))


def postings(w: DataFrame, evergreen_pattern: str) -> DataFrame:
    """All postings in the wrapper rows, mapped to the silver columns plus `text`."""
    gh = _jobs(w, "greenhouse", S.GREENHOUSE_BODY).select(
        "snapshot_id", "ats", "slug",
        F.col("j.id").cast("string").alias("post_id"),
        F.col("j.internal_job_id").cast("string").alias("job_id"),
        F.col("j.company_name").alias("company_name"),
        F.col("j.title").alias("title"),
        F.col("j.location.name").alias("location_raw"),
        F.lit(None).cast("string").alias("country"),
        F.lit(None).cast("string").alias("region"),
        F.to_timestamp("j.first_published").alias("posted_at"),
        F.col("j.absolute_url").alias("url"),
        F.coalesce(F.size("j.pay_input_ranges") > 0, F.lit(False)).alias("pay_struct_present"),
        F.col("j.content").alias("raw_text"),
    )
    lists_text = F.concat_ws(" ", F.transform("j.lists", lambda x: F.concat_ws(" ", x["text"], x["content"])))
    lv = _jobs(w, "lever", S.LEVER_BODY).select(
        "snapshot_id", "ats", "slug",
        F.col("j.id").alias("post_id"),
        F.lit(None).cast("string").alias("job_id"),
        F.lit(None).cast("string").alias("company_name"),
        F.col("j.text").alias("title"),
        F.col("j.categories.location").alias("location_raw"),
        F.col("j.country").alias("country"),
        F.lit(None).cast("string").alias("region"),
        F.expr("timestamp_millis(j.createdAt)").alias("posted_at"),
        F.col("j.hostedUrl").alias("url"),
        (F.col("j.salaryRange").isNotNull()
         & (F.col("j.salaryRange.min").isNotNull() | F.col("j.salaryRange.max").isNotNull())).alias("pay_struct_present"),
        F.concat_ws(" ",
                    F.coalesce(F.col("j.descriptionPlain"),
                               F.concat_ws(" ", F.col("j.openingPlain"), F.col("j.descriptionBodyPlain"))),
                    lists_text, F.col("j.additionalPlain"), F.col("j.salaryDescriptionPlain")).alias("raw_text"),
    )
    ab = _jobs(w, "ashby", S.ASHBY_BODY).select(
        "snapshot_id", "ats", "slug",
        F.col("j.id").alias("post_id"),
        F.lit(None).cast("string").alias("job_id"),
        F.lit(None).cast("string").alias("company_name"),
        F.col("j.title").alias("title"),
        F.col("j.location").alias("location_raw"),
        F.col("j.address.postalAddress.addressCountry").alias("country"),
        F.col("j.address.postalAddress.addressRegion").alias("region"),
        F.to_timestamp("j.publishedAt").alias("posted_at"),
        F.col("j.jobUrl").alias("url"),
        F.coalesce(F.length(F.trim("j.compensation.compensationTierSummary")) > 0, F.lit(False)).alias("pay_struct_present"),
        F.col("j.descriptionPlain").alias("raw_text"),
    )
    p = gh.unionByName(lv).unionByName(ab)
    text = clean_text(F.col("raw_text"))
    return (p.withColumn("text", text).drop("raw_text")
            .withColumn("title", _blank_to_null(F.col("title")))
            .withColumn("location_raw", _blank_to_null(F.col("location_raw")))
            .withColumn("country", _blank_to_null(F.col("country")))
            .withColumn("region", _blank_to_null(F.col("region")))
            .withColumn("snapshot_ts", snapshot_ts(F.col("snapshot_id")))
            .withColumn("pay_regex_present", F.col("text").rlike(PAY_REGEX))
            .withColumn("evergreen_regex",
                        F.concat_ws(" ", F.col("title"), F.col("text")).rlike(evergreen_pattern))
            .withColumn("content_sha1", F.sha1(F.col("text")))
            .withColumn("content_len", F.length("text")))


def fetch_log(w: DataFrame) -> DataFrame:
    """w: parse_head(lines) (cheap) or parse_wrapper(lines)."""
    return w.withColumn("snapshot_ts", snapshot_ts(F.col("snapshot_id"))).select(*S.FETCH_LOG_COLS)


# ---------------------------------------------------------------- streaming job

def make_batch_fn(root: str, evergreen_pattern: str, stats: list):
    def process(lines: DataFrame, batch_id: int):
        t0 = time.time()
        spark = lines.sparkSession
        w = parse_wrapper(lines)
        # MEMORY_ONLY: partitions that do not fit are recomputed instead of spilled. Dataproc boot disks are slow
        # (PD-Standard 50 GB ~ 6 MB/s) and DISK_ONLY made batches ~4x slower; disk filling up also got nodes
        # marked "bad" (exit 143) in the first run.
        posts = postings(w, evergreen_pattern).persist(StorageLevel.MEMORY_ONLY)
        try:
            posts.select(*S.POSTING_OBS_COLS).write.mode("overwrite").parquet(
                f"{root}/silver/posting_obs/batch_id={batch_id}")
            t1 = time.time()
            # Explicit 8 hash partitions: the checkpoint pins spark.sql.shuffle.partitions to whatever the first
            # run had (1000 on Dataproc), which made this step write 1000 tiny files per batch (~500 s).
            (posts.select("content_sha1", "text").repartition(CONTENT_PARTITIONS, "content_sha1")
             .dropDuplicates(["content_sha1"])
             .write.mode("overwrite").parquet(f"{root}/silver/posting_content/batch_id={batch_id}"))
            t2 = time.time()
        finally:
            posts.unpersist()
        fetch_log(parse_head(lines)).write.mode("overwrite").parquet(f"{root}/silver/fetch_log/batch_id={batch_id}")
        t3 = time.time()
        n_obs = spark.read.parquet(f"{root}/silver/posting_obs/batch_id={batch_id}").count()
        per_snap = (spark.read.parquet(f"{root}/silver/fetch_log/batch_id={batch_id}")
                    .groupBy("snapshot_id").count().orderBy("snapshot_id").collect())
        snaps = [r["snapshot_id"] for r in per_snap]
        s = {"batch_id": batch_id, "board_rows": sum(r["count"] for r in per_snap),
             "posting_obs_rows": n_obs, "snapshots": snaps, "seconds": round(time.time() - t0, 1),
             "s_posting_obs": round(t1 - t0, 1), "s_posting_content": round(t2 - t1, 1),
             "s_fetch_log": round(t3 - t2, 1)}
        stats.append(s)
        print(f"[bronze_to_silver] batch {batch_id}: {s['board_rows']} board rows, {n_obs} posting rows, "
              f"snapshots {snaps[0] if snaps else '-'}..{snaps[-1] if snaps else '-'} ({len(snaps)}), "
              f"{s['seconds']} s (obs {s['s_posting_obs']}, content {s['s_posting_content']}, "
              f"fetch {s['s_fetch_log']})", flush=True)
    return process


def build_spark(local: bool) -> SparkSession:
    b = SparkSession.builder.appName("ghost-bronze-to-silver")
    if local:
        b = (b.master("local[*]").config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false"))
    else:
        b = b.config("spark.sql.shuffle.partitions", "8")   # AQE is off in streaming: 200 would mean 200 tiny files
    b = (b.config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.json.enablePartialResults", "true")   # one odd field must not null a whole board
         .config("spark.sql.streaming.numRecentProgressUpdates", "1000")
         .config("spark.cleaner.periodicGC.interval", "2min"))   # free old batches' shuffle files sooner
    return b.getOrCreate()


def run(spark: SparkSession, root: str, max_files: int = 12, evergreen_terms: str | None = None) -> list[dict]:
    pattern = evergreen_regex(load_terms(spark, evergreen_terms))
    stats: list[dict] = []
    lines = (spark.readStream.format("text")
             .option("maxFilesPerTrigger", max_files)
             .option("maxFileAge", "3650d")
             .load(f"{root}/{RAW_GLOB}")
             .select("value"))
    q = (lines.writeStream
         .foreachBatch(make_batch_fn(root, pattern, stats))
         .option("checkpointLocation", f"{root}/checkpoints/bronze_to_silver")
         .trigger(availableNow=True)
         .start())
    q.awaitTermination()

    progress = [p if isinstance(p, dict) else json.loads(p.json) for p in q.recentProgress]
    by_id = {p.get("batchId"): p for p in progress}
    for s in stats:   # numInputRows is not used: it counts every re-scan of the batch, not distinct rows
        s["trigger_ms"] = (by_id.get(s["batch_id"], {}).get("durationMs") or {}).get("triggerExecution")
    if stats:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        (spark.createDataFrame([(json.dumps(s),) for s in stats], "value string").coalesce(1)
         .write.mode("overwrite").text(f"{root}/logs/bronze_to_silver/run={ts}"))
    print(f"[bronze_to_silver] done: {len(stats)} batch(es), "
          f"{sum(s['board_rows'] for s in stats)} board rows, "
          f"{sum(s['posting_obs_rows'] for s in stats)} posting rows", flush=True)
    return stats


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--root", required=True, help="gs://bucket or a local directory")
    ap.add_argument("--max-files", type=int, default=12, help="raw part files per micro-batch")
    ap.add_argument("--evergreen-terms", help="path to evergreen_terms.txt (default: repo config/)")
    ap.add_argument("--local", action="store_true", help="run Spark in local mode")
    a = ap.parse_args(argv)
    root = a.root.rstrip("/") if a.root.startswith("gs://") else os.path.abspath(a.root)
    spark = build_spark(a.local or not root.startswith("gs://"))
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    print(f"[bronze_to_silver] Spark {spark.version}, default parallelism {sc.defaultParallelism}, "
          f"executor memory {sc.getConf().get('spark.executor.memory', '?')}, "
          f"executor cores {sc.getConf().get('spark.executor.cores', '?')}", flush=True)
    run(spark, root, a.max_files, a.evergreen_terms)
    spark.stop()


if __name__ == "__main__":
    main()

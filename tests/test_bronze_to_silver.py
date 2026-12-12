"""WP3 tests: run the streaming job on sample_data/ with local Spark and check silver.

Needs Java + pyspark. Skipped on Windows (local Spark there needs winutils); run them on Linux/WSL/Cloud Shell,
or set GHOST_SPARK_TESTS=1 to force.
"""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
if os.name == "nt" and os.environ.get("GHOST_SPARK_TESTS") != "1":
    pytest.skip("local Spark tests are skipped on Windows", allow_module_level=True)
if shutil.which("java") is None:
    pytest.skip("java not found", allow_module_level=True)

from pyspark.sql import functions as F  # noqa: E402

from ghostbusters.streaming import bronze_to_silver as b2s  # noqa: E402
from ghostbusters.streaming import check_silver  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
SAMPLE = REPO / "sample_data"
RAMP_REPOST = "9e0c7a52-0000-4000-8000-000000000001"


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    s = b2s.build_spark(local=True)
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def silver(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("root")
    shutil.copytree(SAMPLE / "raw", root / "raw")
    stats = b2s.run(spark, str(root), max_files=5)       # 18 files -> 4 micro-batches
    obs = spark.read.parquet(str(root / "silver/posting_obs"))
    fl = spark.read.parquet(str(root / "silver/fetch_log"))
    content = spark.read.parquet(str(root / "silver/posting_content"))
    return {"root": root, "stats": stats, "obs": obs, "fl": fl, "content": content}


def test_batches_and_counts(silver):
    assert len(silver["stats"]) == 4
    assert sum(s["board_rows"] for s in silver["stats"]) == 24
    assert silver["fl"].count() == 24
    assert silver["obs"].count() == 74
    by_ats = {r["ats"]: r["count"] for r in silver["obs"].groupBy("ats").count().collect()}
    assert by_ats == {"greenhouse": 24, "lever": 21, "ashby": 29}
    assert list((silver["root"] / "logs/bronze_to_silver").iterdir())


def test_c3_row_counts_and_no_duplicates(silver):
    spark = silver["obs"].sparkSession
    summ = check_silver.read_summaries(spark, str(silver["root"]))
    assert summ.count() == 18 and summ.agg(F.sum("raw_n_jobs")).first()[0] == 74
    rc = check_silver.row_counts(silver["obs"], silver["fl"], summ)
    assert rc.count() == 18 and rc.where(~F.col("pass")).count() == 0
    assert all(r["n"] == 0 for r in check_silver.duplicates(silver["obs"], silver["fl"]).collect())
    fr = {r["ats"]: r for r in check_silver.fill_rates(silver["obs"]).collect()}
    assert all(fr[a]["posted_at_pct"] == 100.0 for a in fr)


def test_c3_catches_rows_lost_before_parsing(silver):
    """A raw row Spark cannot parse must fail C3 (the raw side comes from _SUMMARY.json)."""
    spark = silver["obs"].sparkSession
    summ = check_silver.read_summaries(spark, str(silver["root"]))
    obs = silver["obs"].where("not (ats = 'ashby' and snapshot_id = '20261102T0000Z')")
    fl = silver["fl"].where("not (ats = 'ashby' and snapshot_id = '20261102T0000Z')")
    bad = check_silver.row_counts(obs, fl, summ).where(~F.col("pass")).collect()
    assert [(r["snapshot_id"], r["ats"]) for r in bad] == [("20261102T0000Z", "ashby")]


@pytest.mark.parametrize("path", ["fast", "fallback"])
def test_huge_body_over_jackson_limit(spark, monkeypatch, path):
    """Bodies > 20M chars (Jackson 2.15's max string length) must still parse: the biggest boards are 20-100 MB.
    'fallback' simulates a Spark that ignores maxStringLen, so the built-in string decoding path is used."""
    import json
    if path == "fallback":
        monkeypatch.setattr(b2s, "JSON_OPTS", {})
    jobs = [{"id": i, "internal_job_id": i, "title": f"Job {i}", "location": {"name": "Austin, TX"},
             "first_published": "2026-10-01T10:00:00-05:00", "absolute_url": f"https://x/{i}",
             "content": "&lt;p&gt;Say \"hi\" \\ there&lt;/p&gt;\n" + "x" * 2000} for i in range(10_600)]
    body = json.dumps({"jobs": jobs})
    assert len(body) > 21_000_000
    line = json.dumps({"snapshot_id": "20261111T0300Z", "ats": "greenhouse", "slug": "huge", "fetched_at": "x",
                       "http_status": 200, "elapsed_ms": 1, "bytes": len(body), "n_jobs": len(jobs), "error": None,
                       "body": body}, ensure_ascii=False)
    w = b2s.parse_wrapper(spark.createDataFrame([(line,)], "value string"))
    p = b2s.postings(w, b2s.evergreen_regex(b2s.DEFAULT_EVERGREEN))
    r = p.agg(F.count("*").alias("n"), F.min("text").alias("t"), F.countDistinct("post_id").alias("ids")).first()
    assert r["n"] == 10_600 and r["ids"] == 10_600
    assert r["t"].startswith('Say "hi" \\ there x')


@pytest.mark.parametrize("value", [
    'plain', 'quote " inside', 'backslash \\ alone', 'backslash then n: \\n', 'backslash then quote: \\"',
    'real newline\nand tab\t', 'unicode é ü 中文  ', 'ends with backslash \\', '{"nested": "json \\" str"}',
])
@pytest.mark.parametrize("path", ["fast", "fallback"])
def test_decode_json_string_roundtrip(spark, monkeypatch, value, path):
    import json
    if path == "fallback":
        monkeypatch.setattr(b2s, "JSON_OPTS", {"maxStringLen": "5"})   # every body string is "too long"
    line = json.dumps({"snapshot_id": "s", "ats": "lever", "slug": "x", "error": None, "body": value},
                      ensure_ascii=False)
    got = b2s.parse_wrapper(spark.createDataFrame([(line,)], "value string")).first()
    assert got["slug"] == "x" and got["body"] == value


def test_parse_wrapper_null_body(spark):
    import json
    line = json.dumps({"snapshot_id": "s", "ats": "lever", "slug": "x", "http_status": 503, "n_jobs": None,
                       "error": "http_503", "body": None})
    got = b2s.parse_wrapper(spark.createDataFrame([(line,)], "value string")).first()
    assert got["http_status"] == 503 and got["error"] == "http_503" and got["body"] is None


def test_fetch_log_keeps_failures(silver):
    fl = silver["fl"]
    fail = fl.where("ats = 'lever' and snapshot_id = '20261102T1800Z'").first()
    assert fail["http_status"] == 503 and fail["n_jobs"] is None and fail["error"] == "http_503"
    assert fl.where("slug = 'ghost-404-co'").count() == 6
    assert fl.where("snapshot_ts is null").count() == 0


def test_field_mapping(silver):
    o = silver["obs"]
    gh = (o.where("ats = 'greenhouse' and post_id = '8172508'")
          .withColumn("posted_utc", F.date_format("posted_at", "yyyy-MM-dd HH:mm:ss")).first())
    assert gh["company_name"] == "Stripe" and gh["job_id"] == "3537062" and gh["location_raw"] == "Dublin"
    assert gh["posted_utc"] == "2026-09-03 17:32:53"           # -04:00 converted to UTC (session tz = UTC)
    ab = o.where(f"ats = 'ashby' and post_id = '34413f8d-26bf-4bbc-8ade-eb309a0e2245'").first()
    assert ab["title"] == "Security Engineer, Cloud" and ab["region"] == "NY" and ab["country"] == "USA"
    assert ab["pay_struct_present"] is True
    lv = o.where("ats = 'lever' and post_id like 'ab7e3425%'").first()
    assert lv["country"] == "US" and lv["posted_at"] is not None and lv["pay_regex_present"] is True
    assert o.where("ats = 'greenhouse' and pay_struct_present").count() == 0
    assert o.where("ats = 'ashby' and not pay_struct_present").count() == 0


def test_text_is_clean_and_hashed(silver):
    c = silver["content"]
    assert c.where(F.col("text").rlike("<[a-zA-Z/]|&lt;|&gt;|&amp;|&nbsp;")).count() == 0
    assert c.where(F.length("text") > b2s.MAX_TEXT).count() == 0
    o = silver["obs"]
    assert o.where("content_sha1 is null or content_len = 0").count() == 0
    missing = o.select("content_sha1").distinct().join(c.select("content_sha1").distinct(), "content_sha1", "left_anti")
    assert missing.count() == 0


def test_scenarios_visible_in_silver(silver):
    o = silver["obs"]
    # date reset: stripe fixture[3] keeps its hash but posted_at moves 3 days at s4
    g = o.where("ats = 'greenhouse' and post_id = '8138044'").groupBy().agg(
        F.countDistinct("posted_at").alias("d"), F.countDistinct("content_sha1").alias("h")).first()
    assert (g["d"], g["h"]) == (2, 1)
    # content change: ramp fixture[2] has two hashes
    assert o.where("post_id = '707d5f91-bcf7-42b2-a0e6-8130bf13e56b'").select("content_sha1").distinct().count() == 2
    # repost: same title, location and text as the closed posting
    old = o.where("post_id = 'f564dcf9-9390-4a3f-896f-8047a5086040'").select("title", "location_raw", "content_sha1").distinct()
    new = o.where(f"post_id = '{RAMP_REPOST}'").select("title", "location_raw", "content_sha1").distinct()
    assert old.collect() == new.collect()
    assert o.where(f"post_id = '{RAMP_REPOST}'").agg(F.min("snapshot_id")).first()[0] == "20261102T1800Z"


def test_rerun_processes_only_new_files(spark, silver, tmp_path):
    root = tmp_path / "root"
    shutil.copytree(SAMPLE / "raw", root / "raw", ignore=shutil.ignore_patterns("snapshot_id=20261103T0600Z"))
    first = b2s.run(spark, str(root), max_files=50)
    assert len(first) == 1 and first[0]["board_rows"] == 20
    assert b2s.run(spark, str(root)) == []                                  # nothing new
    shutil.copytree(SAMPLE / "raw/snapshot_id=20261103T0600Z", root / "raw/snapshot_id=20261103T0600Z")
    third = b2s.run(spark, str(root))
    assert len(third) == 1 and third[0]["snapshots"] == ["20261103T0600Z"]
    assert spark.read.parquet(str(root / "silver/posting_obs")).count() == 74


@pytest.mark.parametrize("text,expected", [
    ("The base salary range is $120,000 - $150,000 per year.", True),
    ("Pay: $120k–$150k", True),
    ("USD 120,000 to 150,000", True),
    ("CA$90,000 - CA$110,000", True),
    ("$25/hr - $30/hr", True),
    ("$24.50 – $31.00 per hour", True),
    ("Compensation 135,000 - 160,000 USD", True),
    ("We raised $5 - $10 million in seed funding", False),
    ("$10-20M ARR", False),
    ("Fertility HRA (up to $10,000 per year)", False),
    ("Founded in 2015 - 2016 ", False),
    ("", False),
])
def test_pay_regex(spark, text, expected):
    got = spark.createDataFrame([(text,)], "t string").select(F.col("t").rlike(b2s.PAY_REGEX)).first()[0]
    assert got is expected


@pytest.mark.parametrize("text,expected", [
    ("Join our Talent Community", True),
    ("General Application - Engineering", True),
    ("We are always hiring great people", True),
    ("Build data pipelines in Spark", False),
    ("Senior Engineer", False),
])
def test_evergreen_regex(spark, text, expected):
    pat = b2s.evergreen_regex(b2s.DEFAULT_EVERGREEN)
    assert spark.createDataFrame([(text,)], "t string").select(F.col("t").rlike(pat)).first()[0] is expected


def test_clean_text(spark):
    raw = "&lt;h2&gt;&lt;strong&gt;Who we are&lt;/strong&gt;&lt;/h2&gt;\n&lt;p&gt;Fish &amp;amp; chips&amp;nbsp;&lt;/p&gt;"
    got = spark.createDataFrame([(raw,)], "t string").select(b2s.clean_text(F.col("t"))).first()[0]
    assert got == "Who we are Fish & chips"


def test_cli_local(tmp_path):
    root = tmp_path / "root"
    shutil.copytree(SAMPLE / "raw", root / "raw")
    env = {**os.environ, "PYTHONPATH": str(REPO / "src"), "SPARK_LOCAL_HOSTNAME": "localhost",
           "SPARK_LOCAL_IP": "127.0.0.1"}
    r = subprocess.run([sys.executable, "-m", "ghostbusters.streaming.check_silver", "--root", str(root)],
                       capture_output=True, text=True, env=env)
    assert r.returncode != 0                                     # no silver yet
    subprocess.run([sys.executable, "-m", "ghostbusters.streaming.bronze_to_silver", "--root", str(root)],
                   check=True, capture_output=True, text=True, env=env)
    out = subprocess.run([sys.executable, "-m", "ghostbusters.streaming.check_silver", "--root", str(root)],
                         check=True, capture_output=True, text=True, env=env).stdout
    assert "C3: PASS" in out and "posted_at > 95.0%: PASS" in out and "integrity: PASS" in out

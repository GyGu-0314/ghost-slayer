"""Explicit Spark schemas for the raw wrapper (plan 5.2) and the three ATS bodies (plan 5.3).

Only the fields we use are declared; from_json ignores everything else. That matters for
Greenhouse `metadata[].value`, whose type changes from board to board (string / bool / object / array).
"""

from pyspark.sql.types import (
    ArrayType, BooleanType, DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)


def _s(*fields):
    return StructType([StructField(n, t, True) for n, t in fields])


WRAPPER = _s(
    ("snapshot_id", StringType()), ("ats", StringType()), ("slug", StringType()),
    ("fetched_at", StringType()), ("http_status", IntegerType()), ("elapsed_ms", LongType()),
    ("bytes", LongType()), ("n_jobs", IntegerType()), ("error", StringType()), ("body", StringType()),
)
# Everything but `body`. The wrapper is parsed without its body because Jackson 2.15 (Spark 3.5) refuses
# any single JSON string longer than 20,000,000 chars, and the largest boards' bodies are 20-100 MB.
WRAPPER_HEAD = StructType([f for f in WRAPPER.fields if f.name != "body"])

_POSTAL = _s(("postalAddress", _s(("addressCountry", StringType()), ("addressRegion", StringType()),
                                  ("addressLocality", StringType()))))

GREENHOUSE_JOB = _s(
    ("id", LongType()), ("internal_job_id", LongType()), ("company_name", StringType()),
    ("title", StringType()), ("location", _s(("name", StringType()))),
    ("first_published", StringType()), ("absolute_url", StringType()), ("content", StringType()),
    ("pay_input_ranges", ArrayType(_s(("min_cents", LongType()), ("max_cents", LongType()),
                                      ("currency_type", StringType())))),
)
GREENHOUSE_BODY = _s(("jobs", ArrayType(GREENHOUSE_JOB)))

LEVER_JOB = _s(
    ("id", StringType()), ("text", StringType()),
    ("categories", _s(("location", StringType()), ("team", StringType()), ("commitment", StringType()))),
    ("country", StringType()), ("createdAt", LongType()), ("hostedUrl", StringType()),
    ("descriptionPlain", StringType()), ("openingPlain", StringType()), ("descriptionBodyPlain", StringType()),
    ("lists", ArrayType(_s(("text", StringType()), ("content", StringType())))),
    ("additionalPlain", StringType()), ("salaryDescriptionPlain", StringType()),
    ("salaryRange", _s(("min", DoubleType()), ("max", DoubleType()), ("currency", StringType()),
                       ("interval", StringType()))),
)
LEVER_BODY = ArrayType(LEVER_JOB)          # Lever's top level is an array

ASHBY_JOB = _s(
    ("id", StringType()), ("title", StringType()), ("location", StringType()), ("address", _POSTAL),
    ("publishedAt", StringType()), ("jobUrl", StringType()), ("descriptionPlain", StringType()),
    ("isListed", BooleanType()),
    ("compensation", _s(("compensationTierSummary", StringType()))),
)
ASHBY_BODY = _s(("jobs", ArrayType(ASHBY_JOB)))

# silver column order (plan 5.4)
POSTING_OBS_COLS = [
    "snapshot_id", "snapshot_ts", "ats", "slug", "post_id", "job_id", "company_name", "title",
    "location_raw", "country", "region", "posted_at", "url", "pay_struct_present", "pay_regex_present",
    "evergreen_regex", "content_sha1", "content_len",
]
FETCH_LOG_COLS = ["snapshot_id", "snapshot_ts", "ats", "slug", "http_status", "n_jobs", "bytes", "error"]

"""WP4 tests: build_gold on sample_data/ asserts every scenario in sample_data/README.md, plus feature unit tests.

The Spark part needs Java + pyspark and is skipped on Windows (as in test_bronze_to_silver.py); the pure-Python
feature tests run everywhere.
"""

import os
import shutil
from datetime import datetime
from pathlib import Path

import pytest

from ghostbusters.history import features as FT

REPO = Path(__file__).resolve().parents[1]
SAMPLE = REPO / "sample_data"
CONFIG = REPO / "config"
RAMP_REPOST = "9e0c7a52-0000-4000-8000-000000000001"
SNAP = ["20261102T0000Z", "20261102T0600Z", "20261102T1200Z", "20261102T1800Z", "20261103T0000Z", "20261103T0600Z"]


def ts(i):   # snapshot i (1-based) -> datetime
    return datetime.strptime(SNAP[i - 1], "%Y%m%dT%H%MZ")


# ---------------------------------------------------------------- features (no Spark)

@pytest.fixture(scope="module")
def mapper():
    return FT.LocationMapper(FT.read_csv_text((CONFIG / "city_to_state.csv").read_text(encoding="utf-8")))


@pytest.mark.parametrize("loc,country,region,expected", [
    ("San Francisco, CA", None, None, "CA"),
    ("New York, NY (HQ)", None, None, "NY"),
    ("New York, New York, United States", None, None, "NY"),
    ("Seattle, San Francisco, New York City", None, None, None),        # several states -> null
    ("San Francisco, CA; New York, NY", None, None, None),
    ("Remote", None, None, None),
    ("Remote - California", None, None, "CA"),
    ("Toronto, ON", None, None, "ON"),
    ("London, ON", None, None, "ON"),
    ("Chicago, IL", None, None, "IL"),
    ("Springfield, IL", None, None, "IL"),
    ("Tel Aviv, IL", None, None, None),                               # Israel, not Illinois
    ("Bangalore, IN", None, None, None),
    ("Berlin, DE", None, None, None),
    ("Dublin", None, None, None),
    ("Portland, OR", None, None, "OR"),
    ("Denver", None, None, "CO"),
    ("London, United Kingdom", "GB", None, None),                     # Lever country decides
    ("New York, NY", "US", None, "NY"),
    ("North America", "US", None, None),
    ("Anywhere", "USA", "California ", "CA"),                         # Ashby region first
    ("Toronto", "Canada", "Ontario", "ON"),
    ("Seattle, Washington", None, None, "WA"),
    ("Washington, DC", None, None, "DC"),
    (None, None, None, None),
])
def test_location_mapper(mapper, loc, country, region, expected):
    assert mapper(loc, country, region) == expected


@pytest.fixture(scope="module")
def classify():
    return FT.TitleClassifier(FT.parse_rules((CONFIG / "title_rules.yaml").read_text(encoding="utf-8")))


@pytest.mark.parametrize("title,family,seniority", [
    ("Senior Software Engineer, Payments", "engineering", "senior"),
    ("Staff Machine Learning Engineer", "data_ml", "staff_plus"),
    ("Data Scientist, New Grad", "data_ml", "intern_newgrad"),
    ("Software Engineering Intern (Summer 2027)", "engineering", "intern_newgrad"),
    ("Product Manager, Payments", "product", "ic"),
    ("Senior Product Manager", "product", "senior"),
    ("Product Designer", "design", "ic"),
    ("Product Marketing Manager", "marketing", "ic"),
    ("Sales Engineer", "sales", "ic"),
    ("Account Executive, AI Sales", "sales", "ic"),
    ("Customer Success Manager", "customer", "ic"),
    ("Director of Engineering", "engineering", "manager_plus"),
    ("Engineering Manager, Infrastructure", "engineering", "manager_plus"),
    ("Senior Accountant", "g_and_a", "senior"),
    ("Recruiter", "g_and_a", "ic"),
    ("Manager, Software Engineering", "engineering", "manager_plus"),
    ("Abuse Investigator", "other", "ic"),
    (None, "other", "ic"),
])
def test_title_classifier(classify, title, family, seniority):
    assert classify(title) == (family, seniority)


def test_rules_fallback_parser_matches_yaml():
    yaml = pytest.importorskip("yaml")
    text = (CONFIG / "title_rules.yaml").read_text(encoding="utf-8")
    real = yaml.safe_load(text)
    import builtins
    orig = builtins.__import__

    def no_yaml(name, *a, **k):
        if name == "yaml":
            raise ImportError
        return orig(name, *a, **k)
    builtins.__import__ = no_yaml
    try:
        assert FT.parse_rules(text) == real
    finally:
        builtins.__import__ = orig


def test_pay_laws_six_rows():
    rows = FT.read_csv_text((CONFIG / "pay_laws.csv").read_text(encoding="utf-8"))
    assert sorted(r["state_code"] for r in rows) == ["CA", "CO", "IL", "NY", "ON", "WA"]
    for r in rows:
        datetime.strptime(r["pay_law_effective_date"], "%Y-%m-%d")
        assert r["source_url"].startswith("https://")
    assert {r["state_code"]: r["pay_law_effective_date"] for r in rows}["ON"] == "2026-01-01"


def test_sql_file_in_sync():
    from ghostbusters.history import gold_sql
    path = REPO / "sql" / "spark_gaps_and_islands.sql"
    assert path.read_text(encoding="utf-8") == gold_sql.full_sql(), \
        "run: python -m ghostbusters.history.build_gold --dump-sql sql/spark_gaps_and_islands.sql"


# ---------------------------------------------------------------- build_gold on sample_data (Spark)

def _spark_ok():
    try:
        import pyspark  # noqa: F401
    except ImportError:
        return False
    if os.name == "nt" and os.environ.get("GHOST_SPARK_TESTS") != "1":
        return False
    return shutil.which("java") is not None


spark_only = pytest.mark.skipif(not _spark_ok(), reason="needs pyspark + java (skipped on Windows)")


@pytest.fixture(scope="module")
def gold(tmp_path_factory):
    if not _spark_ok():
        pytest.skip("needs pyspark + java")
    from ghostbusters.history import build_gold as bg
    from ghostbusters.streaming import bronze_to_silver as b2s
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    root = tmp_path_factory.mktemp("gold_root")
    shutil.copytree(SAMPLE / "raw", root / "raw")
    shutil.copytree(SAMPLE / "registry", root / "registry")
    spark = b2s.build_spark(local=True)
    spark.sparkContext.setLogLevel("ERROR")
    b2s.run(spark, str(root), max_files=6)
    summary = bg.build(spark, str(root), str(CONFIG))
    read = lambda t: spark.read.parquet(str(root / "gold" / t)).toPandas()  # noqa: E731
    out = {t: read(t) for t in bg.TABLES}
    out["summary"] = summary
    out["root"] = root
    # second run with a registry that drops lever/palantir: the board must disappear from gold
    reg2 = root / "registry2.csv"
    reg2.write_text("ats,slug\nashby,ramp\ngreenhouse,stripe\n", encoding="utf-8")
    root2 = tmp_path_factory.mktemp("gold_root2")
    shutil.copytree(root / "silver", root2 / "silver")
    bg.build(spark, str(root2), str(CONFIG), str(reg2))
    out["fp_reg2"] = spark.read.parquet(str(root2 / "gold/fact_posting")).toPandas()
    spark.stop()
    return out


def _fixture_ids(name, key):
    import json
    d = json.loads((REPO / "tests/fixtures" / name).read_text(encoding="utf-8"))
    jobs = d if isinstance(d, list) else d["jobs"]
    return [str(j[key]) for j in jobs]


@pytest.fixture(scope="module")
def keys():
    gh = _fixture_ids("greenhouse_stripe.json", "id")
    lv = _fixture_ids("lever_palantir.json", "id")
    ab = _fixture_ids("ashby_ramp.json", "id")
    return {"gh": [f"greenhouse:stripe:{i}" for i in gh], "lv": [f"lever:palantir:{i}" for i in lv],
            "ab": [f"ashby:ramp:{i}" for i in ab], "repost": f"ashby:ramp:{RAMP_REPOST}"}


def _post(gold, key):
    fp = gold["fact_posting"]
    r = fp[fp.post_key == key]
    assert len(r) == 1, key
    return r.iloc[0]


def _events(gold, key):
    fe = gold["fact_event"]
    return sorted((r.event_type, r.event_ts.to_pydatetime()) for r in fe[fe.post_key == key].itertuples())


@spark_only
def test_tables_and_unique_key(gold):
    fp = gold["fact_posting"]
    assert len(fp) == 16                                   # 5 + 5 + 5 fixtures + 1 repost
    assert fp.post_key.is_unique
    assert gold["summary"]["post_key_unique"]
    assert set(gold["dim_company"].company_key) == {"greenhouse:stripe", "lever:palantir", "ashby:ramp"}
    assert set(gold["dim_company"].board_status) == {"ACTIVE"}      # Ramp 5 -> 5, Stripe 5 -> 4: not EMPTIED
    assert len(gold["dim_role"]) == 50
    assert len(gold["dim_jurisdiction"]) == 51 + 13
    j = gold["dim_jurisdiction"].set_index("state_code")
    assert str(j.loc["ON", "pay_law_effective_date"]) == "2026-01-01"
    assert j["pay_law_effective_date"].notna().sum() == 6
    assert len(gold["fact_snapshot"]) == 18                # 6 snapshots x 3 ATS
    assert gold["dim_date"]["date"].is_unique


@spark_only
def test_registry_filter_drops_untracked_board(gold):
    """Only boards in active_boards.csv: the 404 board never appears; a board removed from the list vanishes."""
    assert not gold["fact_posting"].company_key.str.contains("ghost-404-co").any()
    assert not gold["fact_snapshot"].empty
    assert gold["fact_snapshot"].n_boards_fail.sum() == 1    # only the lever 503; the 404 board is untracked
    assert set(gold["fp_reg2"].company_key) == {"greenhouse:stripe", "ashby:ramp"}


@spark_only
def test_controls_have_no_events(gold, keys):
    for k in (keys["gh"][0], keys["lv"][0], keys["lv"][2], keys["ab"][0], keys["ab"][3], keys["ab"][4]):
        p = _post(gold, k)
        assert p.status == "OPEN" and p.present_at_start, k
        assert _events(gold, k) == [], k


@spark_only
def test_greenhouse_scenarios(gold, keys):
    gh = keys["gh"]
    # 1: listed s1-s3 -> CLOSED at s4 (first valid snapshot without it)
    p = _post(gold, gh[1])
    assert p.status == "CLOSED" and p.closed_ts.to_pydatetime() == ts(4)
    assert _events(gold, gh[1]) == [("CLOSED", ts(4))]
    # 2: missing only in s3 -> flicker, merged, no event
    p = _post(gold, gh[2])
    assert p.status == "OPEN" and p.n_flickers == 1 and p.n_segments == 1
    assert _events(gold, gh[2]) == []
    # 3: first_published +3 days at s4, same content -> DATE_RESET
    p = _post(gold, gh[3])
    assert _events(gold, gh[3]) == [("DATE_RESET", ts(4))]
    assert p.n_date_resets == 1 and p.status == "OPEN"
    # 4: absent s3-s4 -> CLOSED at s3, REOPENED at s5, open at the end
    p = _post(gold, gh[4])
    assert _events(gold, gh[4]) == [("CLOSED", ts(3)), ("REOPENED", ts(5))]
    assert p.status == "OPEN" and p.n_segments == 2 and pd_isnull(p.closed_ts)


@spark_only
def test_lever_failed_fetch_closes_nothing(gold, keys):
    lv = keys["lv"]
    fe = gold["fact_event"]
    closed_at_s4 = fe[(fe.event_type == "CLOSED") & (fe.event_ts == ts(4))]
    assert closed_at_s4[closed_at_s4.company_key == "lever:palantir"].empty
    # 3 is missing in s4 only because the fetch failed: control
    assert _post(gold, lv[3]).status == "OPEN" and _events(gold, lv[3]) == []
    assert _post(gold, lv[3]).n_flickers == 0             # s4 is not a valid snapshot, so not even a gap
    # 1: listed s1, s2 -> CLOSED at s3
    assert _post(gold, lv[1]).status == "CLOSED"
    assert _events(gold, lv[1]) == [("CLOSED", ts(3))]
    # 4: missing only in the last snapshot -> CLOSED_UNCONFIRMED, no CLOSED event
    p = _post(gold, lv[4])
    assert p.status == "CLOSED_UNCONFIRMED" and pd_isnull(p.closed_ts)
    assert _events(gold, lv[4]) == []
    # no DATE_RESET for Lever at all
    assert fe[(fe.company_key == "lever:palantir") & (fe.event_type == "DATE_RESET")].empty


@spark_only
def test_ashby_scenarios(gold, keys):
    ab = keys["ab"]
    # 1: listed s1, s2 -> CLOSED at s3, reposted by the new id
    p = _post(gold, ab[1])
    assert p.status == "CLOSED" and p.reposted
    assert _events(gold, ab[1]) == [("CLOSED", ts(3))]
    # new id: OPENED at s4, not present at start, repost_of = ab[1]
    n = _post(gold, keys["repost"])
    assert not n.present_at_start and n.status == "OPEN"
    assert n.repost_of == ab[1] and not n.reposted
    assert _events(gold, keys["repost"]) == [("OPENED", ts(4))]
    # 2: CONTENT_CHANGED at s5
    p = _post(gold, ab[2])
    assert _events(gold, ab[2]) == [("CONTENT_CHANGED", ts(5))]
    assert p.n_content_changes == 1
    # only one repost pair in the whole sample
    fp = gold["fact_posting"]
    assert fp.reposted.sum() == 1 and fp.repost_of.notna().sum() == 1


@spark_only
def test_event_totals(gold):
    counts = gold["fact_event"].event_type.value_counts().to_dict()
    assert counts == {"CLOSED": 4, "REOPENED": 1, "OPENED": 1, "DATE_RESET": 1, "CONTENT_CHANGED": 1}
    st = gold["fact_posting"].status.value_counts().to_dict()
    assert st == {"OPEN": 12, "CLOSED": 3, "CLOSED_UNCONFIRMED": 1}


@spark_only
def test_features_in_fact_posting(gold, keys):
    fp = gold["fact_posting"].set_index("post_key")
    # Ramp postings are in NY / CA -> pay law applies; the Stripe Dublin posting has no state -> pay_required null
    assert fp.loc[keys["ab"][0], "state_code"] in ("NY", "CA")
    assert bool(fp.loc[keys["ab"][0], "pay_required"]) is True
    dublin = fp[fp.location_raw == "Dublin"]
    assert len(dublin) and dublin.state_code.isna().all() and dublin.pay_required.isna().all()
    assert (fp.age_days >= 0).all()
    assert fp.stale_90.equals(fp.age_days >= 90)
    assert fp.role_key.notna().all()
    assert set(fp.role_key) <= set(gold["dim_role"].role_key)
    assert set(fp.state_code.dropna()) <= set(gold["dim_jurisdiction"].state_code)


def pd_isnull(v):
    import pandas as pd
    return pd.isna(v)

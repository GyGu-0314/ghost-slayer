"""WP7: signal and Ghost Index formulas (sql/signals.sql, sql/ghost_index.sql) on a tiny hand-made gold."""
import math

import duckdb
import pandas as pd
import pytest

from ghostbusters.scoring import run_scoring as rs

SMALL = {"MIN_N": 4, "S2_MIN": 2, "S3_MIN": 2, "S3_MIN_OBS": 8, "S5_MIN": 2, "K": 10,
         "G3_DEFINED": 1, "G3_NONZERO": 1, "BOARD_MIN_N": 4, "BOARD_MIN_SIGNALS": 1, "BOARD_TOP": 2}


def posting(ck, i, stale=False, status="OPEN", reposted=False, n_obs=10, resets=0, req=None, pay=True):
    ats = ck.split(":")[0]
    return dict(post_key=f"{ck}:{i}", company_key=ck, ats=ats, stale_90=stale, status=status, reposted=reposted,
                n_obs=n_obs, n_date_resets=resets, pay_required=req, pay_present=pay)


@pytest.fixture()
def con():
    rows = []
    # A: greenhouse, 4 postings, 3 stale, 2 closed (1 reposted), 2 with date reset, 2 pay-required without pay
    rows += [posting("greenhouse:a", 0, stale=True, status="CLOSED", reposted=True, resets=1, req=True, pay=False),
             posting("greenhouse:a", 1, stale=True, status="CLOSED", resets=1, req=True, pay=False),
             posting("greenhouse:a", 2, stale=True), posting("greenhouse:a", 3)]
    # B: greenhouse, 4 postings, none stale, nothing else
    rows += [posting("greenhouse:b", i) for i in range(4)]
    # C: lever, 5 postings, 1 stale (S3 never defined for lever)
    rows += [posting("lever:c", 0, stale=True)] + [posting("lever:c", i) for i in range(1, 5)]
    # D: greenhouse, 3 postings -> below MIN_N, not scored
    rows += [posting("greenhouse:d", i, stale=True) for i in range(3)]
    # E: on a GONE board -> excluded everywhere
    rows += [posting("ashby:e", i, stale=True) for i in range(6)]
    # F: on the exclusion list
    rows += [posting("lever:f", i, stale=True) for i in range(6)]
    fp = pd.DataFrame(rows)
    dc = pd.DataFrame({"company_key": ["greenhouse:a", "greenhouse:b", "lever:c", "greenhouse:d", "ashby:e", "lever:f"],
                       "board_status": ["ACTIVE", "ACTIVE", "FAILING", "ACTIVE", "GONE", "ACTIVE"]})
    c = duckdb.connect()
    c.register("fp_df", fp); c.register("dc_df", dc)
    c.execute("CREATE TABLE fact_posting AS SELECT * FROM fp_df")
    c.execute("CREATE TABLE dim_company AS SELECT * FROM dc_df")
    c.execute("CREATE TABLE board_exclusions AS SELECT 'lever:f' AS company_key, 'aggregator' AS reason")
    rs.run(c, SMALL)
    return c


def row(con, ck):
    return con.execute("SELECT * FROM scores WHERE company_key = ?", [ck]).df().iloc[0]


def test_exclusions_and_min_n(con):
    assert sorted(x[0] for x in con.execute("SELECT company_key FROM scores").fetchall()) == \
        ["greenhouse:a", "greenhouse:b", "lever:c"]
    assert con.execute("SELECT COUNT(*) FROM scorable_posting").fetchone()[0] == 16  # a 4 + b 4 + c 5 + d 3


def test_smoothing_uses_population_rate(con):
    p0 = con.execute("SELECT p0_s1 FROM signal_p0").fetchone()[0]
    assert p0 == pytest.approx(7 / 16)  # stale: a 3 + c 1 + d 3
    a = row(con, "greenhouse:a")
    assert a.s1_raw == pytest.approx(0.75)
    assert a.s1 == pytest.approx((3 + 10 * p0) / (4 + 10))


def test_denominators(con):
    a, b, c = row(con, "greenhouse:a"), row(con, "greenhouse:b"), row(con, "lever:c")
    assert a.s2_raw == pytest.approx(0.5) and pd.isna(b.s2)         # b has no closes
    assert a.s3_raw == pytest.approx(0.5)
    assert pd.isna(c.s3)  # S3 never for lever
    assert a.s5_raw == pytest.approx(1.0) and pd.isna(b.s5)


def test_percentiles_and_gi(con):
    a, b, c = row(con, "greenhouse:a"), row(con, "greenhouse:b"), row(con, "lever:c")
    # S1 ranked within ATS: a > b among greenhouse; c alone in lever -> 0
    assert a.p1 == 1.0 and b.p1 == 0.0 and c.p1 == 0.0
    # S3 is defined for a and b (greenhouse, 4 postings seen 8+ times): a 1, b 0. S2 and S5 only for a -> 0.
    # GI(a) = 100 * (1 + 0 + 1 + 0) / 4 = 50; GI(b) = 100 * (0 + 0) / 2 = 0; c has S1 only.
    assert a.n_signals == 4 and a.p3 == 1.0 and a.gi == pytest.approx(50.0) and a.tier == "Haunted"
    assert b.n_signals == 2 and b.gi == 0.0 and b.tier == "Alive"
    assert c.only_s1 and c.n_signals == 1


def test_wilson_interval(con):
    a = row(con, "greenhouse:a")
    p, n, z = 0.75, 4, 1.96
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    assert a.s1_wilson_lo == pytest.approx(centre - half, abs=1e-4)
    assert a.s1_wilson_hi == pytest.approx(centre + half, abs=1e-4)


def test_g3_gate_drops_signal():
    c = duckdb.connect()
    c.execute("CREATE TABLE fact_posting AS SELECT * FROM (VALUES "
              + ",".join(f"('greenhouse:x:{i}', 'greenhouse:x', 'greenhouse', {str(i < 2).lower()}, 'OPEN', false, 1, 0, NULL, true)"
                         for i in range(5))
              + ") t(post_key, company_key, ats, stale_90, status, reposted, n_obs, n_date_resets, pay_required, pay_present)")
    c.execute("CREATE TABLE dim_company AS SELECT 'greenhouse:x' AS company_key, 'ACTIVE' AS board_status")
    c.execute("CREATE TABLE board_exclusions (company_key VARCHAR, reason VARCHAR)")
    rs.run(c, {**SMALL, "G3_DEFINED": 200})
    cov = dict(c.execute("SELECT signal, in_gi FROM signal_coverage").fetchall())
    assert cov == {"S1": True, "S2": False, "S3": False, "S5": False}

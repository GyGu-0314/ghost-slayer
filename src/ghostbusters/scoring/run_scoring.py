"""WP7: signals and Ghost Index on the gold star schema with DuckDB (plan 6.3-6.4).

    python -m ghostbusters.scoring.run_scoring                       # gold in data/processed/gold
    python -m ghostbusters.scoring.run_scoring --gold <dir> --no-evidence

Runs sql/signals.sql then sql/ghost_index.sql, writes data/processed/scores.parquet and (unless --no-evidence)
docs/evidence/{scores_top.csv, gi_distribution.csv, signal_coverage.csv, scoring_summary.csv, sensitivity.md}.
"""
import argparse
import time
from pathlib import Path

import duckdb
import pandas as pd

REPO = Path(__file__).resolve().parents[3]
TABLES = ["fact_posting", "fact_event", "fact_snapshot", "dim_company", "dim_role", "dim_jurisdiction", "dim_date"]
PARAMS = {"MIN_N": 20, "S2_MIN": 5, "S3_MIN": 20, "S3_MIN_OBS": 8, "S5_MIN": 10, "K": 10,
          "G3_DEFINED": 200, "G3_NONZERO": 30, "BOARD_MIN_N": 50, "BOARD_MIN_SIGNALS": 1, "BOARD_TOP": 20}
SIGNALS = ["s1", "s2", "s3", "s5"]


def sql_text(name: str, params: dict) -> str:
    s = (REPO / "sql" / name).read_text(encoding="utf-8")
    for k, v in params.items():
        s = s.replace("${" + k + "}", str(v))
    assert "${" not in s, f"unreplaced parameter in {name}"
    return s


def connect(gold: Path, exclusions: Path | None = None) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    for t in TABLES:
        d = gold / t
        if d.exists():
            con.execute(f"CREATE OR REPLACE VIEW {t} AS SELECT * FROM read_parquet('{d.as_posix()}/**/*.parquet')")
    ex = exclusions if exclusions is not None else REPO / "config" / "board_exclusions.csv"
    if ex.exists():
        con.execute(f"CREATE OR REPLACE TABLE board_exclusions AS SELECT company_key, reason "
                    f"FROM read_csv('{ex.as_posix()}', header=true, all_varchar=true)")
    else:
        con.execute("CREATE OR REPLACE TABLE board_exclusions (company_key VARCHAR, reason VARCHAR)")
    return con


def run(con: duckdb.DuckDBPyConnection, params: dict | None = None) -> float:
    """Run both SQL files; returns elapsed seconds."""
    p = {**PARAMS, **(params or {})}
    t0 = time.perf_counter()
    for f in ["signals.sql", "ghost_index.sql"]:
        con.execute(sql_text(f, p))
    return time.perf_counter() - t0


def md_table(df: pd.DataFrame) -> str:
    rows = ["| " + " | ".join(map(str, df.columns)) + " |", "|" + "---|" * len(df.columns)]
    rows += ["| " + " | ".join(map(str, r)) + " |" for r in df.itertuples(index=False)]
    return "\n".join(rows)


def sensitivity(con) -> pd.DataFrame:
    """Drop one signal at a time, recompute GI from the same percentiles, Spearman vs the full GI."""
    df = con.execute("SELECT company_key, n_postings, p1, p2, p3, p5, gi FROM scores").df()
    inc = dict(con.execute("SELECT lower(signal), in_gi FROM signal_coverage").fetchall())
    used = [s for s in SIGNALS if inc.get(s)]
    rows = []
    for drop in used:
        if drop == "s1":
            continue  # GI requires S1
        keep = [s for s in used if s != drop]
        num = sum(df["p" + s[1:]].fillna(0) for s in keep)
        den = sum(df["p" + s[1:]].notna().astype(int) for s in keep)
        gi2 = 100 * num / den
        for scope, m in [("all scored", df.index == df.index), ("N >= 50", df.n_postings >= 50)]:
            rows.append({"dropped": drop.upper(), "scope": scope, "companies": int(m.sum()),
                         "spearman_vs_full_gi": round(df.loc[m, "gi"].corr(gi2[m], method="spearman"), 3)})
    return pd.DataFrame(rows)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--gold", default=str(REPO / "data/processed/gold"))
    ap.add_argument("--out", default=str(REPO / "data/processed/scores.parquet"))
    ap.add_argument("--no-evidence", action="store_true")
    a = ap.parse_args(argv)
    con = connect(Path(a.gold))
    secs = run(con)
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY (SELECT s.*, COALESCE(c.company_name, c.slug) AS company_name, c.slug "
                f"FROM scores s JOIN dim_company c USING (company_key) ORDER BY gi DESC) "
                f"TO '{out.as_posix()}' (FORMAT parquet)")

    cov = con.execute("SELECT * FROM signal_coverage ORDER BY signal").df()
    p0 = con.execute("SELECT * FROM signal_p0").df()
    tiers = con.execute("""SELECT tier, COUNT(*) n, COUNT(*) FILTER (WHERE n_postings >= 50) n_50plus
                           FROM scores GROUP BY 1 ORDER BY 1""").df()
    print(f"scored {con.execute('SELECT COUNT(*) FROM scores').fetchone()[0]} companies in {secs:.2f} s")
    print(cov.to_string(index=False)); print(p0.round(4).to_string(index=False)); print(tiers.to_string(index=False))
    top = con.execute("""
        SELECT l.board, l.rank, l.company_key, COALESCE(c.company_name, c.slug) AS company_name, l.ats,
               l.n_postings, l.n_open, ROUND(100 * l.s1_raw, 1) AS s1_pct, ROUND(100 * l.s1_wilson_lo, 1) AS s1_lo,
               ROUND(100 * l.s1_wilson_hi, 1) AS s1_hi, ROUND(100 * l.s2_raw, 1) AS s2_pct,
               ROUND(100 * l.s3_raw, 1) AS s3_pct, ROUND(100 * l.s5_raw, 1) AS s5_pct,
               l.n_signals, l.gi, l.tier
        FROM leaderboard l JOIN dim_company c USING (company_key) ORDER BY l.board DESC, l.rank""").df()
    print(top[top.board == "shame"].head(10).to_string(index=False))
    if a.no_evidence:
        return
    ev = REPO / "docs" / "evidence"
    top.to_csv(ev / "scores_top.csv", index=False)
    con.execute("SELECT * FROM gi_distribution").df().to_csv(ev / "gi_distribution.csv", index=False)
    cov.to_csv(ev / "signal_coverage.csv", index=False)
    summ = con.execute("""
        SELECT (SELECT COUNT(*) FROM scorable_posting) AS scorable_postings,
               (SELECT COUNT(DISTINCT company_key) FROM scorable_posting) AS scorable_boards,
               COUNT(*) AS scored_companies, COUNT(*) FILTER (WHERE n_postings >= 50) AS companies_50plus,
               COUNT(*) FILTER (WHERE tier = 'Ghost Town') AS ghost_town, COUNT(*) FILTER (WHERE tier = 'Haunted') AS haunted,
               COUNT(*) FILTER (WHERE tier = 'Alive') AS alive, COUNT(*) FILTER (WHERE only_s1) AS only_s1,
               SUM(n_postings) AS postings_in_scored, SUM(s1_x) AS stale_in_scored,
               ROUND(100.0 * SUM(s1_x) / SUM(n_postings), 2) AS zombie_rate_scored_pct,
               ROUND(MEDIAN(gi), 1) AS median_gi
        FROM scores""").df()
    summ["p0_s1"], summ["p0_s2"], summ["p0_s3"], summ["p0_s5"] = [round(float(p0[c][0]), 4) for c in p0.columns]
    summ["duckdb_seconds"] = round(secs, 2)
    summ.to_csv(ev / "scoring_summary.csv", index=False)
    sens = sensitivity(con)
    (ev / "sensitivity.md").write_text(
        "# GI sensitivity: drop one signal at a time (plan 6.4 item 6)\n\n"
        "GI recomputed from the same percentiles without the named signal; Spearman rank correlation with the "
        "full GI. Generated by `src/ghostbusters/scoring/run_scoring.py`.\n\n"
        + md_table(sens) + "\n", encoding="utf-8")
    print(sens.to_string(index=False))
    print("wrote", out, "and docs/evidence/{scores_top,gi_distribution,signal_coverage,scoring_summary}.csv, sensitivity.md")


if __name__ == "__main__":
    main()

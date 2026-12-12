"""C1 ask it twice + MongoDB index check (plan 6.5 / WP9). Run from the repo root after load_mongo:

    python scripts/ask_twice.py

Same questions answered twice: DuckDB SQL over the gold Parquet, and MQL over MongoDB Atlas.
  Q1 zombie rate over all postings of scored companies (the `postings` collection)
  Q2 zombie rate of each of the top 5 companies on the shame leaderboard
Integers (postings, stale postings) must match exactly; rates are compared at 6 decimals.
Also: explain() of postings.find({company_key}) with the index vs a forced collection scan.
Writes docs/evidence/ask_twice.csv and docs/evidence/perf_mongo.csv. Never prints the connection string.
"""
import sys
import time
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))
from ghostbusters.scoring import run_scoring as rs  # noqa: E402

MQL_Q1 = [{"$group": {"_id": None, "postings": {"$sum": 1},
                      "stale": {"$sum": {"$cond": ["$stale_90", 1, 0]}}}}]


def mql_q2(keys):
    return [{"$match": {"company_key": {"$in": keys}}},
            {"$group": {"_id": "$company_key", "postings": {"$sum": 1},
                        "stale": {"$sum": {"$cond": ["$stale_90", 1, 0]}}}}]


def main():
    from dotenv import dotenv_values
    from pymongo import MongoClient
    env = dotenv_values(REPO / ".env")
    db = MongoClient(env["MONGODB_URI"], serverSelectionTimeoutMS=20000)[env.get("MONGODB_DB") or "ghostslayer"]

    con = rs.connect(REPO / "data/processed/gold")
    rs.run(con)
    t0 = time.perf_counter()
    d1 = con.execute("""SELECT COUNT(*) AS postings, COUNT(*) FILTER (WHERE COALESCE(stale_90, false)) AS stale
                        FROM scorable_posting WHERE company_key IN (SELECT company_key FROM scores)""").fetchone()
    top5 = [r[0] for r in con.execute("SELECT company_key FROM leaderboard WHERE board = 'shame' ORDER BY rank LIMIT 5").fetchall()]
    d2 = dict((r[0], (r[1], r[2])) for r in con.execute(f"""
        SELECT company_key, COUNT(*), COUNT(*) FILTER (WHERE COALESCE(stale_90, false)) FROM scorable_posting
        WHERE company_key IN ({','.join("'" + k + "'" for k in top5)}) GROUP BY 1""").fetchall())
    t_sql = time.perf_counter() - t0

    t0 = time.perf_counter()
    m1 = list(db.postings.aggregate(MQL_Q1))[0]
    mtop5 = [d["_id"] for d in db.companies.find({"shame_rank": {"$lte": 5}}, {"_id": 1}).sort("shame_rank", 1)]
    m2 = {d["_id"]: (d["postings"], d["stale"]) for d in db.postings.aggregate(mql_q2(mtop5))}
    t_mql = time.perf_counter() - t0

    rows = [{"question": "Q1 zombie rate, all postings of scored companies", "company_key": "ALL",
             "sql_postings": d1[0], "sql_stale": d1[1], "mql_postings": m1["postings"], "mql_stale": m1["stale"]}]
    for i, k in enumerate(top5):
        mk = mtop5[i] if i < len(mtop5) else None
        rows.append({"question": f"Q2 shame rank {i + 1}", "company_key": k, "mql_company_key": mk,
                     "sql_postings": d2[k][0], "sql_stale": d2[k][1],
                     "mql_postings": m2.get(mk, (None, None))[0], "mql_stale": m2.get(mk, (None, None))[1]})
    df = pd.DataFrame(rows)
    df["sql_rate"] = (df.sql_stale / df.sql_postings).round(6)
    df["mql_rate"] = (df.mql_stale / df.mql_postings).round(6)
    same_key = df.get("mql_company_key").fillna(df.company_key) == df.company_key
    df["match"] = same_key & (df.sql_postings == df.mql_postings) & (df.sql_stale == df.mql_stale)
    df.to_csv(REPO / "docs/evidence/ask_twice.csv", index=False)
    print(df.drop(columns=["mql_company_key"]).to_string(index=False))
    print(f"\nDuckDB {t_sql:.2f} s · MQL {t_mql:.2f} s · ALL MATCH: {bool(df.match.all())}")

    # index vs collection scan for one company's postings
    k = top5[0]
    perf = []
    for label, hint in [("index postings.company_key", [("company_key", 1)]), ("forced collection scan", [("$natural", 1)])]:
        ex = db.command("explain", {"find": "postings", "filter": {"company_key": k}, "hint": dict(hint)},
                        verbosity="executionStats")["executionStats"]
        perf.append({"query": f"postings.find({{company_key: '{k}'}})", "plan": label, "nReturned": ex["nReturned"],
                     "totalDocsExamined": ex["totalDocsExamined"], "totalKeysExamined": ex["totalKeysExamined"],
                     "executionTimeMillis": ex["executionTimeMillis"]})
    pf = pd.DataFrame(perf)
    pf.to_csv(REPO / "docs/evidence/perf_mongo.csv", index=False)
    print("\n" + pf.to_string(index=False))


if __name__ == "__main__":
    main()

"""C7: the MCP demo questions (docs/final/mcp_demo.md) answered independently with MQL (pymongo).

    python scripts/mcp_checks.py          # all 5 questions
    python scripts/mcp_checks.py --q 2    # only question 2 (for the live demo)

Prints each MQL pipeline and its result and saves docs/evidence/mcp_checks.csv, so Claude's answers over MCP
can be compared with them line by line. Never prints the connection string.
"""
import json
import sys
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]

CHECKS = [
    ("Q1 companies per tier", "companies",
     [{"$group": {"_id": "$tier", "companies": {"$sum": 1}}}, {"$sort": {"_id": 1}}]),
    ("Q2 Ghost Town, > 50 postings, top 5 by GI", "companies",
     [{"$match": {"tier": "Ghost Town", "n_postings": {"$gt": 50}}}, {"$sort": {"gi": -1, "_id": 1}}, {"$limit": 5},
      {"$project": {"_id": 1, "n_postings": 1, "gi": 1, "zombie_rate": 1, "n_evidence": {"$size": "$evidence"},
                    "oldest_evidence_age_days": {"$max": "$evidence.age_days"}}}]),
    ("Q3 Atlas Search: Stripe", "companies",
     [{"$search": {"index": "company_name", "text": {"query": "stripe", "path": "name"}}}, {"$limit": 3},
      {"$project": {"_id": 1, "name": 1, "gi": 1, "tier": 1, "zombie_rate": 1, "n_postings": 1,
                    "score": {"$meta": "searchScore"}}}]),
    ("Q4 CA open postings, pay required, no range", "postings",
     [{"$match": {"state_code": "CA", "status": "OPEN", "pay_required": True}},
      {"$group": {"_id": None, "postings": {"$sum": 1}, "no_range": {"$sum": {"$cond": ["$pay_present", 0, 1]}}}},
      {"$project": {"_id": 0, "postings": 1, "no_range": 1, "share": {"$divide": ["$no_range", "$postings"]}}}]),
    ("Q5 zombie rate by ATS", "postings",
     [{"$group": {"_id": "$ats", "postings": {"$sum": 1}, "stale": {"$sum": {"$cond": ["$stale_90", 1, 0]}}}},
      {"$project": {"postings": 1, "stale": 1, "zombie_rate": {"$divide": ["$stale", "$postings"]}}},
      {"$sort": {"_id": 1}}]),
]


def main():
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--q", type=int, choices=range(1, len(CHECKS) + 1), help="run only this question")
    a = ap.parse_args()
    from dotenv import dotenv_values
    from pymongo import MongoClient
    env = dotenv_values(REPO / ".env")
    db = MongoClient(env["MONGODB_URI"], serverSelectionTimeoutMS=20000)[env.get("MONGODB_DB") or "ghostslayer"]
    rows = []
    for i, (name, coll, pipe) in enumerate(CHECKS, 1):
        if a.q and i != a.q:
            continue
        try:
            res = list(db[coll].aggregate(pipe))
        except Exception as e:  # noqa: BLE001  (e.g. search index not READY yet)
            res = [{"error": f"{type(e).__name__}: {e}"[:200]}]
        print(f"\n== {name}\n   db.{coll}.aggregate({json.dumps(pipe)})")
        for r in res:
            print("  ", json.dumps(r, default=str))
        rows.append({"check": name, "collection": coll, "pipeline": json.dumps(pipe),
                     "result": json.dumps(res, default=str)})
    if not a.q:  # the evidence file always holds all five
        pd.DataFrame(rows).to_csv(REPO / "docs/evidence/mcp_checks.csv", index=False)
        print("\nsaved docs/evidence/mcp_checks.csv")


if __name__ == "__main__":
    sys.exit(main())

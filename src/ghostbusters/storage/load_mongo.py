"""WP8: load scores + evidence into MongoDB Atlas (database MONGODB_DB, default ghostslayer).

    python -m ghostbusters.storage.load_mongo --dry-run   # build the documents, print sizes, write nothing
    python -m ghostbusters.storage.load_mongo             # drop + reload both collections, indexes, Atlas Search

Collections
  companies  _id = company_key; one document per scored company (N >= 20): name, ATS, counts, raw and smoothed
             signals, percentiles, GI, tier, S1 Wilson interval, leaderboard rank, and an embedded `evidence`
             array (<= 30: oldest open postings, repost pairs, date resets) with title, location, dates and URL.
  postings   _id = post_key; every posting of a scored company (no text): company, title, location, state, dates,
             status, age, stale_90, pay flags, URL. If the estimate exceeds 350 MB only US/CA postings are loaded.

The connection string is read from .env (MONGODB_URI) and is never printed.
Needs data/processed/scores.parquet (run `python -m ghostbusters.scoring.run_scoring` first).
"""
import argparse
import json
import math
import os
import sys
from datetime import date, datetime
from pathlib import Path

import pandas as pd

from ghostbusters.scoring import run_scoring as rs

REPO = Path(__file__).resolve().parents[3]
LIMIT_MB = 350
N_OLDEST, N_REPOST, N_RESET = 15, 10, 5


def clean(v):
    """pandas/numpy values -> plain BSON-friendly Python values."""
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if v is pd.NaT or v is pd.NA:
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, date) and not isinstance(v, datetime):
        return datetime(v.year, v.month, v.day)
    if hasattr(v, "item"):  # numpy scalar
        return clean(v.item())
    return v


def records(df: pd.DataFrame) -> list[dict]:
    cols = list(df.columns)
    return [{c: clean(x) for c, x in zip(cols, row)} for row in df.itertuples(index=False, name=None)]


def build(gold: Path):
    con = rs.connect(gold)
    rs.run(con)
    con.execute("CREATE OR REPLACE TABLE scored_posting AS SELECT p.* FROM scorable_posting p "
                "WHERE company_key IN (SELECT company_key FROM scores)")
    comp = con.execute("""
        SELECT s.company_key AS _id, COALESCE(c.company_name, c.slug) AS name, s.ats, c.slug,
               s.n_postings, s.n_open,
               s.s1_x AS stale_postings, ROUND(s.s1_raw, 6) AS zombie_rate, ROUND(s.s1, 6) AS s1_smoothed,
               ROUND(s.s1_wilson_lo, 6) AS zombie_rate_lo95, ROUND(s.s1_wilson_hi, 6) AS zombie_rate_hi95,
               s.s2_n AS confirmed_closes, s.s2_x AS reposted_closes, ROUND(s.s2_raw, 6) AS repost_rate,
               s.s3_n AS s3_eligible, s.s3_x AS date_reset_postings, ROUND(s.s3_raw, 6) AS date_reset_rate,
               s.s5_n AS pay_required_postings, s.s5_x AS pay_hidden_postings, ROUND(s.s5_raw, 6) AS pay_hidden_rate,
               ROUND(s.p1, 4) AS p_s1, ROUND(s.p2, 4) AS p_s2, ROUND(s.p3, 4) AS p_s3, ROUND(s.p5, 4) AS p_s5,
               s.n_signals, s.only_s1, s.gi, s.tier, c.board_status,
               (SELECT rank FROM leaderboard l WHERE l.company_key = s.company_key AND board = 'shame') AS shame_rank,
               (SELECT rank FROM leaderboard l WHERE l.company_key = s.company_key AND board = 'good') AS good_rank
        FROM scores s JOIN dim_company c USING (company_key) ORDER BY s.company_key""").df()
    ev_old = con.execute(f"""
        SELECT company_key, 'oldest_open' AS kind, title, location_raw AS location, posted_date, first_seen_ts AS first_seen,
               last_seen_ts AS last_seen, ROUND(age_days, 1) AS age_days, url
        FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY company_key ORDER BY age_days DESC, post_key) rn
              FROM scored_posting WHERE status = 'OPEN') WHERE rn <= {N_OLDEST}""").df()
    ev_rep = con.execute(f"""
        SELECT company_key, 'repost' AS kind, title, location, old_last_seen, new_first_seen, url, new_url
        FROM (SELECT o.company_key, o.title, o.location_raw AS location, o.last_seen_ts AS old_last_seen,
                     n.first_seen_ts AS new_first_seen, o.url, n.url AS new_url,
                     ROW_NUMBER() OVER (PARTITION BY o.company_key ORDER BY n.first_seen_ts DESC, o.post_key) rn
              FROM scored_posting n JOIN scored_posting o ON o.post_key = n.repost_of) WHERE rn <= {N_REPOST}""").df()
    ev_dr = con.execute(f"""
        SELECT company_key, 'date_reset' AS kind, title, location, event_ts AS reset_seen, posted_before, posted_after, url
        FROM (SELECT e.company_key, p.title, p.location_raw AS location, e.event_ts, e.old_value AS posted_before,
                     e.new_value AS posted_after, p.url,
                     ROW_NUMBER() OVER (PARTITION BY e.company_key ORDER BY e.event_ts DESC, e.post_key) rn
              FROM fact_event e JOIN scored_posting p USING (post_key) WHERE e.event_type = 'DATE_RESET') WHERE rn <= {N_RESET}""").df()
    evidence: dict[str, list] = {}
    for df in (ev_old, ev_rep, ev_dr):
        for r in records(df):
            ck = r.pop("company_key")
            evidence.setdefault(ck, []).append({k: v for k, v in r.items() if v is not None})
    companies = records(comp)
    for d in companies:
        d["evidence"] = evidence.get(d["_id"], [])
        for k in [k for k, v in d.items() if v is None]:
            del d[k]  # undefined signal = field absent
    posts_df = con.execute("""
        SELECT p.post_key AS _id, p.company_key, COALESCE(c.company_name, c.slug) AS company_name, p.ats, p.title,
               p.location_raw AS location, p.state_code, p.country, p.job_family, p.seniority, p.posted_date,
               p.first_seen_ts AS first_seen, p.last_seen_ts AS last_seen, p.closed_ts, p.status,
               CAST(p.age_days AS DOUBLE) AS age_days, COALESCE(p.stale_90, false) AS stale_90,
               COALESCE(p.pay_present, false) AS pay_present, p.pay_required, COALESCE(p.reposted, false) AS reposted,
               p.n_date_resets, p.n_obs, p.url
        FROM scored_posting p JOIN dim_company c USING (company_key) ORDER BY p.post_key""").df()
    return con, companies, posts_df


def bson_mb(docs: list[dict], sample: int = 2000) -> float:
    import bson
    if not docs:
        return 0.0
    step = max(1, len(docs) // sample)
    s = [len(bson.encode(d)) for d in docs[::step]]
    return sum(s) / len(s) * len(docs) / 1e6


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--gold", default=str(REPO / "data/processed/gold"))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)

    con, companies, posts_df = build(Path(a.gold))
    posts = records(posts_df)
    for d in posts:
        for k in [k for k, v in d.items() if v is None]:
            del d[k]
    mb_c, mb_p = bson_mb(companies), bson_mb(posts)
    print(f"companies: {len(companies):,} docs ≈ {mb_c:.1f} MB · postings: {len(posts):,} docs ≈ {mb_p:.1f} MB")
    if mb_c + mb_p > LIMIT_MB:
        posts = [d for d in posts if d.get("country") in ("US", "CA") or d.get("state_code")]
        mb_p = bson_mb(posts)
        print(f"over {LIMIT_MB} MB -> postings limited to US/CA: {len(posts):,} docs ≈ {mb_p:.1f} MB")
    if a.dry_run:
        print("dry run: nothing written")
        return

    from dotenv import dotenv_values
    from pymongo import ASCENDING, DESCENDING, MongoClient
    env = dotenv_values(REPO / ".env")
    uri = env.get("MONGODB_URI") or os.environ.get("MONGODB_URI")
    if not uri:
        sys.exit("MONGODB_URI missing in .env")
    db = MongoClient(uri, serverSelectionTimeoutMS=20000, compressors="zlib")[env.get("MONGODB_DB") or "ghostslayer"]
    db.command("ping")
    print("connected to Atlas, database", db.name)
    for name, docs in (("companies", companies), ("postings", posts)):
        db[name].drop()
        for i in range(0, len(docs), 1000):
            db[name].insert_many(docs[i:i + 1000], ordered=False)
            if (i // 1000) % 20 == 19:
                print(f"    {name}: {i + 1000:,} / {len(docs):,}", flush=True)
        print(f"  {name}: inserted {db[name].count_documents({}):,}")
    db.postings.create_index([("company_key", ASCENDING)])
    db.postings.create_index([("stale_90", ASCENDING), ("status", ASCENDING)])
    db.companies.create_index([("gi", DESCENDING)])
    db.companies.create_index([("tier", ASCENDING), ("n_postings", DESCENDING)])
    print("  B-tree indexes: postings.company_key, postings.stale_90+status, companies.gi, companies.tier+n_postings")

    spec = json.loads((REPO / "infra" / "atlas_search_indexes.json").read_text(encoding="utf-8"))
    try:
        from pymongo.operations import SearchIndexModel
        for s in spec:
            coll = db[s["collection"]]
            if any(ix.get("name") == s["name"] for ix in coll.list_search_indexes()):
                print(f"  Atlas Search index {s['collection']}.{s['name']} exists")
                continue
            coll.create_search_index(SearchIndexModel(definition=s["definition"], name=s["name"]))
            print(f"  Atlas Search index {s['collection']}.{s['name']} requested (READY in ~1 min)")
    except Exception as e:  # noqa: BLE001
        print(f"  could not create Atlas Search indexes from the driver ({type(e).__name__}); "
              "create them in the Atlas UI from infra/atlas_search_indexes.json")
    st = db.command("dbStats")
    print(f"dbStats: dataSize {st['dataSize'] / 1e6:.1f} MB, storageSize {st['storageSize'] / 1e6:.1f} MB, "
          f"indexSize {st['indexSize'] / 1e6:.1f} MB")


if __name__ == "__main__":
    main()

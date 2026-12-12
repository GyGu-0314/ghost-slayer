"""C2 + C4 against the live ATS APIs (plan 6.5). Run on your own machine (needs internet), from the repo root:

    python scripts/check_against_source.py

C2  5 random ACTIVE boards (seed 42): job count from the live API now vs the board's count in the freeze
    snapshot (dim_company.last_n_jobs). Pass if within 5% (the live call is ~1 day after the freeze).
C4  10 random CLOSED postings (seed 42; boards not GONE/EMPTIED/excluded): is the post_id still on the live board?
    Pass if at most 1 of 10 is still listed.
Writes docs/evidence/c2_source_check.csv and docs/evidence/c4_closed_check.csv. One request per board, polite UA.

    python scripts/check_against_source.py --c2-aligned

C2 again on the same 5 boards, but time-aligned: the board's count in the newest complete raw snapshot in GCS
(the collector keeps running after the freeze) vs the live API right after. This separates pipeline errors from
normal churn between the freeze and the live call. Writes docs/evidence/c2_source_check_aligned.csv.
"""
import os
import random
import sys
import time
from pathlib import Path

import duckdb
import pandas as pd
import requests

REPO = Path(__file__).resolve().parents[1]
GOLD = REPO / "data/processed/gold"
URLS = {"greenhouse": "https://boards-api.greenhouse.io/v1/boards/{slug}/jobs",
        "lever": "https://api.lever.co/v0/postings/{slug}?mode=json",
        "ashby": "https://api.ashbyhq.com/posting-api/job-board/{slug}"}


def live_ids(sess, ats, slug):
    r = sess.get(URLS[ats].format(slug=slug), timeout=(10, 90))
    if r.status_code != 200:
        return r.status_code, None
    doc = r.json()
    jobs = doc if ats == "lever" else doc.get("jobs", [])
    return 200, {str(j.get("id")) for j in jobs}


def latest_counts(root, wanted):
    """Board job counts in the newest complete raw snapshot: {(ats, slug): (snapshot_id, n_jobs)}."""
    import gzip
    import io
    import json
    import re
    sys.path.insert(0, str(REPO / "src"))
    from ghostbusters.storage import fs
    snaps = [d.split("=", 1)[1] for d in fs.list_dirs(root, "raw/") if d.startswith("snapshot_id=")]
    for snap in reversed(snaps):
        if all(fs.exists(root, f"raw/snapshot_id={snap}/ats={a}/_SUMMARY.json") for a in URLS):
            break
    else:
        sys.exit("no complete snapshot found")
    out = {}
    for ats in sorted({a for a, _ in wanted}):
        need = {s.lower() for a, s in wanted if a == ats}
        parts = sorted(p for p in fs.list_files(root, f"raw/snapshot_id={snap}/ats={ats}/") if p.endswith(".jsonl.gz"))
        for rel in parts:
            print(f"  reading {rel} ...", flush=True)
            with gzip.open(io.BytesIO(fs.read_bytes(root, rel)), "rt", encoding="utf-8") as f:
                for line in f:
                    m = re.search(r'"slug":\s*"([^"]+)"', line[:2000])
                    if not m or m.group(1).lower() not in need:
                        continue
                    row = json.loads(line)
                    out[(ats, row["slug"])] = (snap, row.get("n_jobs"))
                    need.discard(row["slug"].lower())
            if not need:
                break
    return out


def c2_aligned(sess, c2):
    """C2 with both counts taken at (almost) the same time: newest raw snapshot vs the live API right after."""
    root = os.environ.get("ROOT") or f"gs://{os.environ.get('BUCKET', '')}"
    if root == "gs://":
        sys.exit("set BUCKET in .env")
    print(f"C2 (aligned): newest complete snapshot under {root.split('/')[0]}//<bucket>, then the live API")
    snap_counts = latest_counts(root, [(b.ats, b.slug) for b in c2.itertuples()])
    rows = []
    for b in c2.itertuples():
        snap, n_snap = snap_counts.get((b.ats, b.slug), (None, None))
        st, ids = live_ids(sess, b.ats, b.slug)
        live = len(ids) if ids is not None else None
        diff = None if live is None or not n_snap else round(100 * (live - n_snap) / n_snap, 2)
        rows.append({"company_key": b.company_key, "snapshot_id": snap, "snapshot_n_jobs": n_snap,
                     "live_utc": pd.Timestamp.utcnow().strftime("%Y-%m-%d %H:%M"), "http_status": st,
                     "live_n_jobs": live, "diff_pct": diff, "pass": diff is not None and abs(diff) <= 5})
        time.sleep(1)
    df = pd.DataFrame(rows)
    df.to_csv(REPO / "docs/evidence/c2_source_check_aligned.csv", index=False)
    print(df.to_string(index=False))
    print(f"\nC2 aligned: {int(df['pass'].sum())}/{len(df)} within 5% -> docs/evidence/c2_source_check_aligned.csv")


def main():
    from dotenv import dotenv_values, load_dotenv
    load_dotenv(REPO / ".env")
    email = dotenv_values(REPO / ".env").get("CONTACT_EMAIL") or os.environ.get("CONTACT_EMAIL", "")
    sess = requests.Session()
    sess.headers["User-Agent"] = f"GhostSlayer-ADSP32030/1.0 (UChicago course project; contact: {email})"
    con = duckdb.connect()
    for t in ["fact_posting", "dim_company"]:
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{(GOLD / t).as_posix()}/*.parquet')")
    ex = pd.read_csv(REPO / "config/board_exclusions.csv").company_key.tolist()

    boards = con.execute("SELECT company_key, ats, slug, last_n_jobs FROM dim_company "
                         "WHERE board_status = 'ACTIVE' AND last_n_jobs >= 20 ORDER BY company_key").df()
    boards = boards[~boards.company_key.isin(ex)]
    c2 = boards.sample(5, random_state=42)
    if "--c2-aligned" in sys.argv:
        return c2_aligned(sess, c2)
    rows = []
    for b in c2.itertuples():
        st, ids = live_ids(sess, b.ats, b.slug)
        live = len(ids) if ids is not None else None
        diff = None if live is None else round(100 * (live - b.last_n_jobs) / b.last_n_jobs, 2)
        rows.append({"company_key": b.company_key, "freeze_n_jobs": b.last_n_jobs, "http_status": st,
                     "live_n_jobs": live, "diff_pct": diff, "pass": diff is not None and abs(diff) <= 5})
        time.sleep(1)
    c2df = pd.DataFrame(rows)
    c2df.to_csv(REPO / "docs/evidence/c2_source_check.csv", index=False)
    print("C2 live job count vs freeze snapshot\n" + c2df.to_string(index=False))

    closed = con.execute("""SELECT p.post_key, p.company_key, p.ats, p.slug, p.post_id, p.title, p.closed_ts, p.url
                            FROM fact_posting p JOIN dim_company c USING (company_key)
                            WHERE p.status = 'CLOSED' AND c.board_status NOT IN ('GONE', 'EMPTIED')
                            ORDER BY p.post_key""").df()
    closed = closed[~closed.company_key.isin(ex)]
    random.seed(42)
    c4 = closed.iloc[sorted(random.sample(range(len(closed)), 10))]
    rows, cache = [], {}
    for p in c4.itertuples():
        key = (p.ats, p.slug)
        if key not in cache:
            cache[key] = live_ids(sess, p.ats, p.slug)
            time.sleep(1)
        st, ids = cache[key]
        still = None if ids is None else str(p.post_id) in ids
        rows.append({"post_key": p.post_key, "title": p.title, "closed_detected_utc": p.closed_ts,
                     "board_http_status": st, "still_listed": still, "url": p.url})
    c4df = pd.DataFrame(rows)
    c4df.to_csv(REPO / "docs/evidence/c4_closed_check.csv", index=False)
    print("\nC4 CLOSED postings: still on the live board?\n" + c4df.drop(columns=["url"]).to_string(index=False))
    n_still = int((c4df.still_listed == True).sum())  # noqa: E712
    print(f"\nC2: {int(c2df['pass'].sum())}/5 within 5% · C4: {n_still}/10 still listed "
          f"({'PASS' if n_still <= 1 else 'FAIL'}, rule: at most 1)")


if __name__ == "__main__":
    sys.exit(main())

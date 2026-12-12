"""Look at collected postings: turn one raw part file into a readable CSV (opens in Excel).

    python scripts/peek_snapshot.py                         # greenhouse, latest snapshot, part 0
    python scripts/peek_snapshot.py --ats lever --part 3
    python scripts/peek_snapshot.py --slug stripe           # find one company (scans parts until found)
    python scripts/peek_snapshot.py --root data/raw_test    # local data instead of the bucket

Writes data/peek/<snapshot>_<ats>_<part or slug>.csv (git-ignored) and prints a short preview.
Only basic fields are pulled out here; the real normalisation is the Spark job in WP3.
"""

import argparse
import csv
import gzip
import io
import json
import os
import re
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ghostbusters.storage import fs  # noqa: E402

COLS = ["ats", "slug", "company", "title", "location", "posted_at", "url"]


def jobs_from_row(row):
    """Yield dicts with COLS from one raw row (one board fetch)."""
    if not row.get("body"):
        return
    doc = json.loads(row["body"])
    ats, slug = row["ats"], row["slug"]
    if ats == "greenhouse":
        for j in doc.get("jobs", []):
            yield {"company": j.get("company_name") or slug, "title": j.get("title"),
                   "location": (j.get("location") or {}).get("name"),
                   "posted_at": j.get("first_published"), "url": j.get("absolute_url")}
    elif ats == "lever":
        for j in doc:
            ms = j.get("createdAt")
            yield {"company": slug, "title": j.get("text"),
                   "location": (j.get("categories") or {}).get("location"),
                   "posted_at": datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                   if isinstance(ms, (int, float)) else None,
                   "url": j.get("hostedUrl")}
    elif ats == "ashby":
        for j in doc.get("jobs", []):
            yield {"company": slug, "title": j.get("title"), "location": j.get("location"),
                   "posted_at": j.get("publishedAt"), "url": j.get("jobUrl")}


def read_part(root, rel):
    if fs.is_gcs(root):
        blob = fs._blob(root, rel)
        data = blob.download_as_bytes()
    else:
        data = Path(fs.join(root, rel)).read_bytes()
    with gzip.open(io.BytesIO(data), "rt", encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)


def main():
    try:
        from dotenv import load_dotenv
        load_dotenv(REPO / ".env")
    except ImportError:
        pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=f"gs://{os.environ.get('BUCKET', '')}")
    ap.add_argument("--snapshot", help="snapshot id (default: latest)")
    ap.add_argument("--ats", default="greenhouse", choices=["greenhouse", "lever", "ashby"])
    ap.add_argument("--part", type=int, default=0)
    ap.add_argument("--slug", help="find this company's board instead of reading one part")
    a = ap.parse_args()
    if a.root == "gs://":
        sys.exit("set BUCKET in .env or pass --root")

    files = [p for p in fs.list_files(a.root, "raw/") if p.endswith(".jsonl.gz") and f"/ats={a.ats}/" in p]
    snaps = sorted({re.search(r"snapshot_id=([^/]+)", p).group(1) for p in files})
    if not snaps:
        sys.exit(f"no raw files for {a.ats} under {a.root}")
    snap = a.snapshot or snaps[-1]
    parts = sorted(p for p in files if f"snapshot_id={snap}/" in p)
    print(f"snapshots available: {', '.join(snaps)}  -> using {snap} ({len(parts)} {a.ats} part files)")

    if a.slug:
        targets, tag = parts, a.slug
    else:
        if a.part >= len(parts):
            sys.exit(f"--part must be 0..{len(parts) - 1}")
        targets, tag = [parts[a.part]], f"part{a.part:04d}"

    out_rows, boards, found = [], Counter(), False
    for rel in targets:
        print(f"reading {rel} ...", flush=True)
        for row in read_part(a.root, rel):
            if a.slug and row["slug"].lower() != a.slug.lower():
                continue
            found = True
            boards[row["http_status"]] += 1
            for j in jobs_from_row(row):
                out_rows.append({"ats": row["ats"], "slug": row["slug"], **j})
        if a.slug and found:
            break
    if a.slug and not found:
        sys.exit(f"{a.slug} not found in {a.ats} snapshot {snap}")

    out = REPO / "data" / "peek" / f"{snap}_{a.ats}_{tag}.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="", encoding="utf-8-sig") as f:   # utf-8-sig so Excel shows accents correctly
        w = csv.DictWriter(f, fieldnames=COLS)
        w.writeheader()
        w.writerows(out_rows)

    print(f"\nboards in this file: {sum(boards.values())} (HTTP status counts: {dict(boards)})")
    print(f"postings: {len(out_rows)} from {len({r['slug'] for r in out_rows})} companies")
    locs = Counter((r["location"] or "(none)") for r in out_rows)
    print("top locations:", "; ".join(f"{k} ({v})" for k, v in locs.most_common(8)))
    print("\nfirst 10 postings:")
    for r in out_rows[:10]:
        print(f"  {r['slug'][:18]:18} | {str(r['title'])[:45]:45} | {str(r['location'])[:28]:28} | {str(r['posted_at'])[:10]}")
    print(f"\nfull table saved to {out.relative_to(REPO)}  (open it in Excel)")


if __name__ == "__main__":
    main()

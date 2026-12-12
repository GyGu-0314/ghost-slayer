"""See the FULL structure of what the collector stores — every field, nothing dropped.

    python scripts/peek_full.py                  # all three ATS, latest snapshot, 3 postings each
    python scripts/peek_full.py --ats lever --n 5
    python scripts/peek_full.py --root data/raw_test --ats greenhouse

For each ATS it reads the first raw part file (~5 MB download) and writes to data/peek/ (git-ignored):
  full_<ats>.json    one raw row exactly as stored: the wrapper fields, any board-level fields,
                     and N complete postings (JD text, pay, departments, ...), pretty-printed
  fields_<ats>.csv   every field path seen across ALL postings in that file, with its type,
                     how often it is filled in, and an example value — open in Excel
"""

import argparse
import csv
import gzip
import io
import json
import os
import re
import sys
from collections import defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ghostbusters.storage import fs  # noqa: E402


def postings_of(ats, doc):
    return doc if ats == "lever" else doc.get("jobs", [])


def board_level(ats, doc):
    """Top-level fields of the API response other than the postings list."""
    return {} if ats == "lever" else {k: v for k, v in doc.items() if k != "jobs"}


def walk(obj, path, out):
    """Collect (path -> value) for every leaf; lists become path[]."""
    if isinstance(obj, dict):
        if not obj:
            out.append((path, obj))
        for k, v in obj.items():
            walk(v, f"{path}.{k}" if path else k, out)
    elif isinstance(obj, list):
        if not obj:
            out.append((path + "[]", obj))
        for v in obj:
            walk(v, path + "[]", out)
    else:
        out.append((path, obj))


def filled(v):
    return v not in (None, "", [], {})


def tname(v):
    return {dict: "object", list: "array", str: "string", bool: "bool", int: "int", float: "float",
            type(None): "null"}[type(v)]


def read_rows(root, rel):
    data = fs._blob(root, rel).download_as_bytes() if fs.is_gcs(root) else Path(fs.join(root, rel)).read_bytes()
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
    ap.add_argument("--ats", nargs="*", default=["greenhouse", "lever", "ashby"])
    ap.add_argument("--n", type=int, default=3, help="complete postings to save per ATS")
    a = ap.parse_args()
    if a.root == "gs://":
        sys.exit("set BUCKET in .env or pass --root")

    all_files = [p for p in fs.list_files(a.root, "raw/") if p.endswith(".jsonl.gz")]
    out_dir = REPO / "data" / "peek"
    out_dir.mkdir(parents=True, exist_ok=True)

    for ats in a.ats:
        files = [p for p in all_files if f"/ats={ats}/" in p]
        snaps = sorted({re.search(r"snapshot_id=([^/]+)", p).group(1) for p in files})
        if not snaps:
            print(f"[{ats}] no raw files, skipped")
            continue
        snap = a.snapshot or snaps[-1]
        rel = sorted(p for p in files if f"snapshot_id={snap}/" in p)[0]
        print(f"[{ats}] reading {rel} ...", flush=True)

        sample_row, n_rows, n_post = None, 0, 0
        stats = defaultdict(lambda: {"types": set(), "filled": 0, "example": None})
        for row in read_rows(a.root, rel):
            n_rows += 1
            if not row.get("body") or row.get("n_jobs") is None:
                continue
            doc = json.loads(row["body"])
            posts = postings_of(ats, doc)
            if sample_row is None and len(posts) >= a.n:
                sample_row = (row, doc)
            for p in posts:
                n_post += 1
                leaves = []
                walk(p, "", leaves)
                seen_here = set()
                for path, v in leaves:
                    s = stats[path]
                    s["types"].add(tname(v))
                    if filled(v) and path not in seen_here:
                        seen_here.add(path)
                        s["filled"] += 1
                        if s["example"] is None:
                            s["example"] = v

        if sample_row is None:
            print(f"[{ats}] no board with >= {a.n} postings in this file")
            continue
        row, doc = sample_row
        wrapper = {k: v for k, v in row.items() if k != "body"}
        wrapper["body"] = f"<{len(row['body']):,} characters of raw API JSON; parsed below>"
        full = {
            "_what_this_is": "One raw row as stored in GCS (one board fetch). 'body' is the API response text.",
            "wrapper_fields": wrapper,
            "board_level_fields": board_level(ats, doc),
            f"first_{a.n}_postings_complete": postings_of(ats, doc)[: a.n],
        }
        jpath = out_dir / f"full_{ats}.json"
        jpath.write_text(json.dumps(full, ensure_ascii=False, indent=2), encoding="utf-8")

        cpath = out_dir / f"fields_{ats}.csv"
        with open(cpath, "w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(["field_path", "types", "filled_in_postings", "filled_pct", "example_value"])
            for path in sorted(stats):
                s = stats[path]
                ex = s["example"]
                ex = ex if isinstance(ex, str) else json.dumps(ex, ensure_ascii=False)
                ex = (ex or "").replace("\r", " ").replace("\n", " ")
                w.writerow([path, "/".join(sorted(s["types"])), s["filled"],
                            f"{100 * s['filled'] / max(n_post, 1):.0f}%", ex[:300]])
        print(f"[{ats}] {n_rows} boards, {n_post} postings in file; {len(stats)} distinct field paths")
        print(f"        sample board: {row['slug']}  ->  {jpath.relative_to(REPO)}")
        print(f"        field list    ->  {cpath.relative_to(REPO)}")

    print("\nOpen with:  notepad data\\peek\\full_greenhouse.json   /   Invoke-Item data\\peek\\fields_greenhouse.csv")


if __name__ == "__main__":
    main()

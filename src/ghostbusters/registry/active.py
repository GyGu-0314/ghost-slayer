"""WP2: build the tracked-board list (registry/active_boards.csv) from one snapshot.

Rule (plan WP2): keep boards with http_status 200 and n_jobs >= 20. Boards whose body was too large
to store (error == "too_large") are also kept -- their n_jobs is unknown but they are clearly large --
and they are never dropped by the sampling step. If more than `max_boards` qualify, sample the rest
at random (seed 42) with each ATS keeping its share of the eligible pool.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import random
import re
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from ghostbusters.storage import fs

ATS_ORDER = ("greenhouse", "lever", "ashby")
_BODY_KEY = b', "body": '   # the collector writes body last with json.dumps default separators


def wrapper_fields(line: bytes) -> dict:
    """Parse one raw row without parsing its (possibly huge) body."""
    i = line.find(_BODY_KEY)
    if i > 0:
        try:
            return json.loads(line[:i] + b"}")
        except json.JSONDecodeError:
            pass
    row = json.loads(line)
    row.pop("body", None)
    return row


def read_part_wrappers(root: str, rel: str) -> list[dict]:
    keep = ("ats", "slug", "http_status", "n_jobs", "bytes", "error")
    out = []
    with gzip.GzipFile(fileobj=io.BytesIO(fs.read_bytes(root, rel))) as f:
        for line in f:
            if line.strip():
                r = wrapper_fields(line)
                out.append({k: r.get(k) for k in keep})
    return out


def snapshot_ids(root: str) -> list[str]:
    return [d.split("=", 1)[1] for d in fs.list_dirs(root, "raw") if d.startswith("snapshot_id=")]


def read_snapshot_boards(root: str, snapshot_id: str, threads: int = 8, progress=print) -> list[dict]:
    parts = sorted(p for p in fs.list_files(root, f"raw/snapshot_id={snapshot_id}/")
                   if re.search(r"/part-\d+\.jsonl\.gz$", p))
    if not parts:
        raise FileNotFoundError(f"no part files under raw/snapshot_id={snapshot_id}/")
    rows, done = [], 0
    with ThreadPoolExecutor(max_workers=threads) as ex:
        for chunk in ex.map(lambda p: read_part_wrappers(root, p), parts):
            rows.extend(chunk)
            done += 1
            if done % 10 == 0 or done == len(parts):
                progress(f"  read {done}/{len(parts)} part files ({len(rows)} boards)")
    return rows


def is_eligible(r: dict, min_jobs: int) -> bool:
    if r.get("http_status") != 200:
        return False
    if r.get("error") == "too_large":
        return True
    return r.get("n_jobs") is not None and r["n_jobs"] >= min_jobs


def select_boards(rows: list[dict], min_jobs: int = 20, max_boards: int = 3000, seed: int = 42):
    """Return the selected rows, sorted by (ats, slug)."""
    pool = {a: sorted((r for r in rows if r["ats"] == a and is_eligible(r, min_jobs)), key=lambda r: r["slug"])
            for a in ATS_ORDER}
    total = sum(len(v) for v in pool.values())
    if total <= max_boards:
        chosen = [r for a in ATS_ORDER for r in pool[a]]
    else:
        # proportional quotas, largest remainder so they sum to max_boards
        exact = {a: max_boards * len(pool[a]) / total for a in ATS_ORDER}
        quota = {a: int(exact[a]) for a in ATS_ORDER}
        for a in sorted(ATS_ORDER, key=lambda a: exact[a] - quota[a], reverse=True)[: max_boards - sum(quota.values())]:
            quota[a] += 1
        rng = random.Random(seed)
        chosen = []
        for a in ATS_ORDER:
            forced = [r for r in pool[a] if r.get("error") == "too_large"]
            rest = [r for r in pool[a] if r.get("error") != "too_large"]
            k = max(0, quota[a] - len(forced))
            chosen += forced + rng.sample(rest, min(k, len(rest)))
    return sorted(chosen, key=lambda r: (ATS_ORDER.index(r["ats"]), r["slug"]))


def stats_table(rows: list[dict], chosen: list[dict], seed_counts: Counter, min_jobs: int) -> list[dict]:
    chosen_keys = {(r["ats"], r["slug"]) for r in chosen}
    out = []
    for a in (*ATS_ORDER, "total"):
        rs = [r for r in rows if a == "total" or r["ats"] == a]
        parsed = [r for r in rs if r.get("n_jobs") is not None]
        sel = [r for r in rs if (r["ats"], r["slug"]) in chosen_keys]
        jobs_all = sum(r["n_jobs"] for r in parsed)
        jobs_sel = sum(r["n_jobs"] or 0 for r in sel)
        small = [r for r in parsed if r["n_jobs"] < min_jobs]
        out.append({
            "ats": a,
            "seed_boards": sum(seed_counts.values()) if a == "total" else seed_counts.get(a, 0),
            "fetched": len(rs),
            "http_200": sum(r.get("http_status") == 200 for r in rs),
            "http_404": sum(r.get("http_status") == 404 for r in rs),
            "other_fail": sum(r.get("http_status") not in (200, 404) for r in rs),
            "parsed_ok": len(parsed),
            "too_large": sum(r.get("error") == "too_large" for r in rs),
            "zero_jobs": sum(r["n_jobs"] == 0 for r in parsed),
            f"lt_{min_jobs}_jobs": len(small),
            f"pct_parsed_lt_{min_jobs}": round(100 * len(small) / len(parsed), 1) if parsed else None,
            "eligible": sum(is_eligible(r, min_jobs) for r in rs),
            "tracked": len(sel),
            "jobs_all_parsed": jobs_all,
            "jobs_tracked_known": jobs_sel,
            "pct_jobs_tracked": round(100 * jobs_sel / jobs_all, 1) if jobs_all else None,
            "bytes_all": sum(r.get("bytes") or 0 for r in rs),
            "bytes_tracked": sum(r.get("bytes") or 0 for r in sel),
        })
    return out


def seed_counts(root: str, repo_seed_text: str | None = None) -> Counter:
    text = fs.read_text(root, "registry/seed_boards.csv") or repo_seed_text or ""
    return Counter((r.get("ats") or "").strip().lower() for r in csv.DictReader(io.StringIO(text)))


def to_csv(rows: list[dict], fields: list[str]) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore", lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue()

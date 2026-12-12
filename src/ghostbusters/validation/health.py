"""WP2: collector health check from the _SUMMARY.json files (no part files are read)."""

from __future__ import annotations

import json
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from ghostbusters.storage import fs

ATS_ORDER = ("greenhouse", "lever", "ashby")
SLOT_HOURS = (0, 6, 12, 18)      # Cloud Scheduler: 10 0,6,12,18 * * * UTC
SLOT_GRACE = timedelta(hours=1)  # a slot counts as missed once this long has passed


def parse_sid(sid: str) -> datetime:
    return datetime.strptime(sid, "%Y%m%dT%H00Z").replace(tzinfo=timezone.utc)


def snapshot_ids(root: str) -> list[str]:
    return [d.split("=", 1)[1] for d in fs.list_dirs(root, "raw") if d.startswith("snapshot_id=")]


def load_summaries(root: str, sids: list[str], workers: int = 8) -> list[dict]:
    """One dict per (snapshot, ats); missing summaries become {'missing': True}.

    One listing call finds which summaries exist, then they are downloaded in parallel.
    """
    existing = set(fs.find_files(root, "raw", "_SUMMARY.json"))
    keys = [(sid, ats) for sid in sids for ats in ATS_ORDER]
    paths = {k: f"raw/snapshot_id={k[0]}/ats={k[1]}/_SUMMARY.json" for k in keys}
    todo = [k for k in keys if paths[k] in existing]
    print(f"reading {len(todo)} summaries ({len(keys) - len(todo)} missing) ...", file=sys.stderr, flush=True)

    with ThreadPoolExecutor(max_workers=workers) as ex:
        texts = dict(zip(todo, ex.map(lambda k: fs.read_text(root, paths[k]), todo)))

    out = []
    for sid, ats in keys:
        text = texts.get((sid, ats))
        out.append({"snapshot_id": sid, "ats": ats, "missing": True} if text is None
                   else {**json.loads(text), "missing": False})
    return out


def flatten(s: dict) -> dict:
    """The row printed / saved for one summary."""
    if s["missing"]:
        return {"snapshot_id": s["snapshot_id"], "ats": s["ats"], "missing": True}
    sc = s.get("status_counts", {})
    n = s.get("n_boards", 0)
    ok = s.get("n_boards_ok", 0)
    n404 = int(sc.get("404", 0))
    src = s.get("registry_source") or ""
    return {
        "snapshot_id": s["snapshot_id"], "ats": s["ats"], "missing": False,
        "registry": "active" if "active_boards" in src else ("seed" if "seed_boards" in src else src),
        "boards": n, "ok": ok, "fail_404": n404, "fail_other": n - ok - n404,
        "jobs": s.get("n_jobs_total", 0),
        "raw_mb": round(s.get("bytes_total", 0) / 1e6, 1),
        "gz_mb": round(s.get("gz_bytes_total", 0) / 1e6, 1),
        "secs": s.get("elapsed_s"),
        "trips": s.get("breaker_trips", 0), "aborted": bool(s.get("aborted")),
        "too_large": int(s.get("error_counts", {}).get("too_large", 0)),
        "timeouts": int(s.get("error_counts", {}).get("timeout", 0)),
        "started_at": s.get("started_at"),
    }


def missed_slots(sids: list[str], now: datetime) -> list[str]:
    """Scheduled slots after the first snapshot that have passed (plus grace) with no snapshot."""
    if not sids:
        return []
    have = set(sids)
    t = parse_sid(sids[0]).replace(minute=0) + timedelta(hours=1)
    out = []
    while t + SLOT_GRACE <= now:
        if t.hour in SLOT_HOURS and t.strftime("%Y%m%dT%H00Z") not in have:
            out.append(t.strftime("%Y%m%dT%H00Z"))
        t += timedelta(hours=1)
    return out


def warnings(rows: list[dict], all_sids: list[str], now: datetime) -> list[str]:
    w = []
    for m in missed_slots(all_sids, now):
        w.append(f"{m}: scheduled snapshot is missing")
    prev = {}
    for r in rows:
        tag = f"{r['snapshot_id']} {r['ats']}"
        if r["missing"]:
            w.append(f"{tag}: _SUMMARY.json missing (task failed or still running)")
            continue
        if r["aborted"]:
            w.append(f"{tag}: aborted by the circuit breaker")
        elif r["trips"]:
            w.append(f"{tag}: circuit breaker tripped {r['trips']}x (429/403 from the ATS)")
        n = r["boards"] or 1
        if r["fail_other"] > 0.02 * n:
            w.append(f"{tag}: {r['fail_other']} non-404 failures ({100 * r['fail_other'] / n:.1f}% of boards)")
        if r["registry"] == "active" and r["fail_404"] > 0.02 * n:
            w.append(f"{tag}: {r['fail_404']} tracked boards returned 404")
        p = prev.get(r["ats"])
        if p and p["boards"] == r["boards"]:
            if r["ok"] < p["ok"] - 0.05 * n:
                w.append(f"{tag}: ok boards fell {p['ok']} -> {r['ok']}")
            if p["jobs"] and r["jobs"] < 0.8 * p["jobs"]:
                w.append(f"{tag}: jobs fell {p['jobs']} -> {r['jobs']}")
        prev[r["ats"]] = r
    return w


COLS = ["snapshot_id", "ats", "registry", "boards", "ok", "fail_404", "fail_other",
        "jobs", "raw_mb", "gz_mb", "secs", "trips"]


def format_table(rows: list[dict]) -> str:
    widths = {"snapshot_id": 15, "ats": 10, "registry": 8}
    lines = ["  ".join(f"{c:>{widths.get(c, 9)}}" if c not in widths else f"{c:<{widths[c]}}" for c in COLS)]
    last = None
    for r in rows:
        if last and r["snapshot_id"] != last:
            lines.append("")
        last = r["snapshot_id"]
        if r["missing"]:
            lines.append(f"{r['snapshot_id']:<15}  {r['ats']:<10}  MISSING")
            continue
        lines.append("  ".join(f"{str(r[c]):>{widths.get(c, 9)}}" if c not in widths else f"{str(r[c]):<{widths[c]}}"
                               for c in COLS))
    return "\n".join(lines)

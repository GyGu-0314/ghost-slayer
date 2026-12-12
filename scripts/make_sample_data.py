"""Build sample_data/: 6 hand-made snapshots from the 3 fixtures (5 postings each), ~1 MB.

    python scripts/make_sample_data.py        # rewrites sample_data/raw and sample_data/registry

Used as unit-test data (WP3, WP4) and as the repo's local demo. Every planned scenario is listed in
SCENARIOS below and in sample_data/README.md; WP4 tests assert the events they should produce.
Snapshots s1..s6 = 2026-11-02 00:00Z .. 2026-11-03 06:00Z, every 6 hours.
"""

import copy
import json
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ghostbusters.collector.main import PartWriter  # noqa: E402

FIX = REPO / "tests" / "fixtures"
OUT = REPO / "sample_data"
T0 = datetime(2026, 11, 2, 0, 0, tzinfo=timezone.utc)
SNAPS = [(T0 + timedelta(hours=6 * i)).strftime("%Y%m%dT%H00Z") for i in range(6)]
ALL = {1, 2, 3, 4, 5, 6}

# posting -> snapshots (1-based) it is listed in. Index = position in the fixture.
SCENARIOS = {
    "greenhouse": {
        0: (ALL, "control"),
        1: ({1, 2, 3}, "CLOSED (absent s4-s6)"),
        2: (ALL - {3}, "absent only in s3 -> flicker, merged, no event"),
        3: (ALL, "DATE_RESET at s4: first_published +3 days, content unchanged"),
        4: ({1, 2, 5, 6}, "absent s3-s4 -> REOPENED at s5"),
    },
    "lever": {   # s4 fetch fails (HTTP 503) -> no posting may be closed because of it
        0: (ALL, "control"),
        1: ({1, 2}, "CLOSED (absent s3, s5, s6; s4 failed)"),
        2: (ALL, "control"),
        3: (ALL, "control (missing in s4 only because the fetch failed)"),
        4: ({1, 2, 3, 4, 5}, "absent only in the last snapshot -> CLOSED_UNCONFIRMED"),
    },
    "ashby": {
        0: (ALL, "control"),
        1: ({1, 2}, "CLOSED (absent s3-s6); reposted as the new posting below"),
        2: (ALL, "CONTENT_CHANGED at s5"),
        3: (ALL, "control"),
        4: (ALL, "control"),
        "repost": ({4, 5, 6}, "new post_id, same title/location/text as ashby[1] -> OPENED at s4, reposted"),
    },
}
LEVER_FAIL_SNAP = 4
BOARD_404 = ("greenhouse", "ghost-404-co")
SLUG = {"greenhouse": "stripe", "lever": "palantir", "ashby": "ramp"}


def load(name):
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def body_for(ats, base, s):
    """API response for board `ats` in snapshot s (1-based)."""
    if ats == "lever":
        jobs = base
    else:
        jobs = base["jobs"]
    out = []
    for key, (snaps, _) in SCENARIOS[ats].items():
        if s not in snaps:
            continue
        if key == "repost":
            j = copy.deepcopy(jobs[1])
            j["id"] = "9e0c7a52-0000-4000-8000-000000000001"
            j["jobUrl"] = f"https://jobs.ashbyhq.com/ramp/{j['id']}"
            j["applyUrl"] = j["jobUrl"] + "/application"
            j["publishedAt"] = (T0 + timedelta(hours=18, minutes=5)).strftime("%Y-%m-%dT%H:%M:%S.000+00:00")
        else:
            j = copy.deepcopy(jobs[key])
        if ats == "greenhouse" and key == 3 and s >= 4:
            fp = datetime.fromisoformat(j["first_published"])
            j["first_published"] = (fp + timedelta(days=3)).isoformat()
        if ats == "ashby" and key == 2 and s >= 5:
            j["descriptionPlain"] += "\n\nUpdated: this role now also covers on-call duties."
        out.append(j)
    if ats == "lever":
        return out
    doc = {k: v for k, v in base.items() if k != "jobs"}
    doc["jobs"] = out
    if ats == "greenhouse":
        doc["meta"] = {"total": len(out)}
    return doc


def row(sid, ats, slug, status, doc):
    body = json.dumps(doc, ensure_ascii=False) if doc is not None else None
    n = None if doc is None else len(doc if isinstance(doc, list) else doc["jobs"])
    fetched = datetime.strptime(sid, "%Y%m%dT%H00Z").replace(tzinfo=timezone.utc) + timedelta(minutes=10)
    return {"snapshot_id": sid, "ats": ats, "slug": slug, "fetched_at": fetched.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "http_status": status, "elapsed_ms": 250, "bytes": len(body.encode()) if body else None,
            "n_jobs": n, "error": None if status == 200 else f"http_{status}", "body": body}


def main():
    bases = {"greenhouse": load("greenhouse_stripe.json"), "lever": load("lever_palantir.json"),
             "ashby": load("ashby_ramp.json")}
    for d in ("raw", "registry"):
        shutil.rmtree(OUT / d, ignore_errors=True)
    for i, sid in enumerate(SNAPS, start=1):
        for ats in ("greenhouse", "lever", "ashby"):
            rows = []
            if ats == "lever" and i == LEVER_FAIL_SNAP:
                rows.append(row(sid, ats, SLUG[ats], 503, None))
            else:
                rows.append(row(sid, ats, SLUG[ats], 200, body_for(ats, bases[ats], i)))
            if ats == BOARD_404[0]:
                rows.append(row(sid, ats, BOARD_404[1], 404, None))
            prefix = f"raw/snapshot_id={sid}/ats={ats}"
            w = PartWriter(str(OUT), prefix)
            for r in rows:
                w.add(r)
            w.flush()
            ok = [r for r in rows if r["n_jobs"] is not None]
            summary = {"snapshot_id": sid, "ats": ats, "collector_version": "sample",
                       "registry_source": "sample_data/registry/active_boards.csv",
                       "n_boards": len(rows), "n_rows_written": len(rows), "n_boards_ok": len(ok),
                       "n_jobs_total": sum(r["n_jobs"] for r in ok),
                       "bytes_total": sum(r["bytes"] or 0 for r in rows), "gz_bytes_total": w.gz_bytes,
                       "n_parts": w.n_parts, "elapsed_s": 1.0, "breaker_trips": 0, "aborted": False,
                       "status_counts": {str(s): sum(r["http_status"] == s for r in rows)
                                         for s in sorted({r["http_status"] for r in rows})},
                       "error_counts": {}}
            p = OUT / prefix / "_SUMMARY.json"
            p.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    reg = OUT / "registry"
    reg.mkdir(parents=True, exist_ok=True)
    (reg / "active_boards.csv").write_text("ats,slug\nashby,ramp\ngreenhouse,stripe\nlever,palantir\n",
                                           encoding="utf-8")
    size = sum(p.stat().st_size for p in OUT.rglob("*") if p.is_file())
    print(f"wrote {len(SNAPS)} snapshots to {OUT} ({size / 1e6:.2f} MB)")


if __name__ == "__main__":
    main()

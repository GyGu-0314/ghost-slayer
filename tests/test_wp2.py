"""Offline tests for WP2: active registry selection and the health check."""

import json
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from ghostbusters.collector.main import PartWriter
from ghostbusters.registry import active
from ghostbusters.validation import health

REPO = Path(__file__).resolve().parents[1]


def raw_row(ats, slug, status=200, n_jobs=25, error=None, body='{"jobs": []}'):
    return {"snapshot_id": "20261111T0300Z", "ats": ats, "slug": slug, "fetched_at": "2026-11-11T03:40:00Z",
            "http_status": status, "elapsed_ms": 5, "bytes": len(body or ""), "n_jobs": n_jobs,
            "error": error, "body": body}


def write_snapshot(root, sid, rows):
    by_ats = {}
    for r in rows:
        by_ats.setdefault(r["ats"], []).append({**r, "snapshot_id": sid})
    for ats, rs in by_ats.items():
        w = PartWriter(str(root), f"raw/snapshot_id={sid}/ats={ats}")
        for r in rs:
            w.add(r)
        w.flush()


def test_wrapper_fields_skips_tricky_body():
    body = json.dumps({"jobs": [{"title": 'He said ", "body": "x"'}], "note": "}"})
    line = json.dumps(raw_row("lever", "acme", body=body), ensure_ascii=False).encode()
    r = active.wrapper_fields(line)
    assert r["slug"] == "acme" and r["n_jobs"] == 25 and "body" not in r
    r2 = active.wrapper_fields(json.dumps(raw_row("lever", "x", status=404, n_jobs=None, body=None)).encode())
    assert r2["http_status"] == 404 and r2["n_jobs"] is None


def test_eligibility():
    assert active.is_eligible(raw_row("greenhouse", "a", n_jobs=20), 20)
    assert not active.is_eligible(raw_row("greenhouse", "a", n_jobs=19), 20)
    assert not active.is_eligible(raw_row("greenhouse", "a", status=404, n_jobs=None), 20)
    assert active.is_eligible(raw_row("greenhouse", "a", n_jobs=None, error="too_large", body=None), 20)
    assert not active.is_eligible(raw_row("greenhouse", "a", n_jobs=None, error="bad_json"), 20)


def make_pool():
    rows = [raw_row("greenhouse", f"g{i:03d}", n_jobs=30) for i in range(60)]
    rows += [raw_row("lever", f"l{i:03d}", n_jobs=30) for i in range(30)]
    rows += [raw_row("ashby", f"a{i:03d}", n_jobs=30) for i in range(10)]
    rows += [raw_row("greenhouse", "big", n_jobs=None, error="too_large", body=None)]
    rows += [raw_row("lever", f"small{i}", n_jobs=3) for i in range(5)]
    return rows


def test_select_all_when_under_cap():
    chosen = active.select_boards(make_pool(), 20, 1000)
    assert len(chosen) == 101
    assert not any(r["slug"].startswith("small") for r in chosen)


def test_select_sampling_proportional_deterministic_keeps_large():
    rows = make_pool()
    c1 = active.select_boards(rows, 20, 50, seed=42)
    c2 = active.select_boards(list(reversed(rows)), 20, 50, seed=42)
    assert [r["slug"] for r in c1] == [r["slug"] for r in c2]
    n = Counter(r["ats"] for r in c1)
    assert len(c1) == 50 and n == {"greenhouse": 30, "lever": 15, "ashby": 5}
    assert "big" in {r["slug"] for r in c1}
    assert c1 == sorted(c1, key=lambda r: (active.ATS_ORDER.index(r["ats"]), r["slug"]))


def test_build_active_registry_script(tmp_path):
    root = tmp_path / "root"
    write_snapshot(root, "20261111T0300Z", make_pool())
    write_snapshot(root, "20261111T0600Z", [raw_row("ashby", "late", n_jobs=99)])
    ev = tmp_path / "ev"
    copy = tmp_path / "copy.csv"
    cmd = [sys.executable, str(REPO / "scripts" / "build_active_registry.py"), "--root", str(root),
           "--max-boards", "50", "--evidence-dir", str(ev), "--copy-to", str(copy)]
    out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    assert "DRY RUN: 50 boards" in out and not (root / "registry" / "active_boards.csv").exists()
    stats = (ev / "registry_stats.csv").read_text().splitlines()
    assert stats[0].startswith("ats,seed_boards") and len(stats) == 5
    assert len((ev / "board_sizes_20261111T0300Z.csv").read_text().splitlines()) == 1 + 106

    subprocess.run(cmd + ["--upload"], capture_output=True, text=True, check=True)
    txt = (root / "registry" / "active_boards.csv").read_text()
    assert txt.splitlines()[0] == "ats,slug" and len(txt.splitlines()) == 51 and "late" not in txt
    assert copy.read_text() == txt
    # same list again is fine; a different list needs --force
    subprocess.run(cmd + ["--upload"], capture_output=True, text=True, check=True)
    r = subprocess.run(cmd + ["--upload", "--max-boards", "40"], capture_output=True, text=True)
    assert r.returncode != 0 and "--force" in r.stderr


def summary(sid, ats, boards=100, ok=98, n404=1, jobs=1000, src="gs://b/registry/active_boards.csv", trips=0):
    return {"snapshot_id": sid, "ats": ats, "registry_source": src, "n_boards": boards, "n_boards_ok": ok,
            "n_jobs_total": jobs, "bytes_total": 5e6, "gz_bytes_total": 1e6, "elapsed_s": 30.0,
            "status_counts": {"200": ok, "404": n404}, "error_counts": {}, "breaker_trips": trips,
            "aborted": False, "started_at": "x"}


def test_health_warnings(tmp_path):
    sids = ["20261111T0300Z", "20261111T0600Z", "20261111T1800Z"]   # 1200Z missed
    for sid in sids:
        for ats in health.ATS_ORDER:
            if sid == "20261111T1800Z" and ats == "ashby":
                continue                                             # missing summary
            s = summary(sid, ats, src="seed_boards.csv" if sid == sids[0] else "active_boards.csv")
            if sid == "20261111T1800Z" and ats == "lever":
                s.update(n_boards_ok=70, n_jobs_total=500, breaker_trips=1)   # 29 non-404 failures
            p = tmp_path / f"raw/snapshot_id={sid}/ats={ats}/_SUMMARY.json"
            p.parent.mkdir(parents=True)
            p.write_text(json.dumps(s))
    assert health.snapshot_ids(str(tmp_path)) == sids
    rows = [health.flatten(s) for s in health.load_summaries(str(tmp_path), sids)]
    now = datetime(2026, 11, 11, 20, 0, tzinfo=timezone.utc)
    w = "\n".join(health.warnings(rows, sids, now))
    assert "20261111T1200Z: scheduled snapshot is missing" in w
    assert "20261111T1800Z ashby: _SUMMARY.json missing" in w
    assert "lever: circuit breaker tripped" in w and "ok boards fell 98 -> 70" in w and "jobs fell 1000 -> 500" in w
    assert "lever: 29 non-404 failures" in w
    assert "greenhouse" not in w and "0600Z" not in w
    assert "MISSING" in health.format_table(rows)
    assert health.missed_slots(sids, datetime(2026, 11, 11, 18, 30, tzinfo=timezone.utc)) == ["20261111T1200Z"]

"""WP2: choose which job boards to keep tracking, from one snapshot (default: the first one).

    python scripts/build_active_registry.py            # dry run: print numbers, write evidence files only
    python scripts/build_active_registry.py --upload   # also write registry/active_boards.csv to the bucket

Rule: http_status 200 and n_jobs >= 20 (boards too large to store also count); at most 3,000 boards,
sampled at random (seed 42) in proportion to each ATS if more qualify. The collector uses
registry/active_boards.csv from its next run on.

Writes (always):  docs/evidence/board_sizes_<snapshot>.csv   one row per board fetch in that snapshot
                  docs/evidence/registry_stats.csv           counts per ATS (used by volume.md)
With --upload:    <root>/registry/active_boards.csv and a copy in config/registry/active_boards.csv
"""

import argparse
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ghostbusters.registry import active  # noqa: E402
from ghostbusters.storage import fs  # noqa: E402


def main(argv=None):
    try:
        from dotenv import load_dotenv
        load_dotenv(REPO / ".env")
    except ImportError:
        pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=f"gs://{os.environ.get('BUCKET', '')}")
    ap.add_argument("--snapshot", help="snapshot id to use (default: the first one)")
    ap.add_argument("--min-jobs", type=int, default=20)
    ap.add_argument("--max-boards", type=int, default=3000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--upload", action="store_true", help="write registry/active_boards.csv under --root")
    ap.add_argument("--force", action="store_true", help="replace an existing, different active_boards.csv")
    ap.add_argument("--evidence-dir", default=str(REPO / "docs" / "evidence"))
    ap.add_argument("--copy-to", default=str(REPO / "config" / "registry" / "active_boards.csv"))
    a = ap.parse_args(argv)
    if a.root == "gs://":
        sys.exit("set BUCKET in .env or pass --root")

    snaps = active.snapshot_ids(a.root)
    if not snaps:
        sys.exit(f"no snapshots under {a.root}/raw/")
    snap = a.snapshot or snaps[0]
    print(f"snapshots found: {len(snaps)} ({snaps[0]} .. {snaps[-1]}); using {snap}")
    print("reading board-level fields from the raw files (bodies are skipped) ...", flush=True)
    rows = active.read_snapshot_boards(a.root, snap)

    repo_seed = REPO / "config" / "registry" / "seed_boards.csv"
    seeds = active.seed_counts(a.root, repo_seed.read_text(encoding="utf-8") if repo_seed.exists() else None)
    chosen = active.select_boards(rows, a.min_jobs, a.max_boards, a.seed)
    stats = active.stats_table(rows, chosen, seeds, a.min_jobs)

    ev = Path(a.evidence_dir)
    ev.mkdir(parents=True, exist_ok=True)
    sizes = sorted(rows, key=lambda r: (active.ATS_ORDER.index(r["ats"]), r["slug"]))
    (ev / f"board_sizes_{snap}.csv").write_text(
        active.to_csv(sizes, ["ats", "slug", "http_status", "n_jobs", "bytes", "error"]), encoding="utf-8")
    for s in stats:
        s["snapshot_id"] = snap
        s["rule"] = f"http_200 and n_jobs>={a.min_jobs} (or too_large); max {a.max_boards}; seed {a.seed}"
    (ev / "registry_stats.csv").write_text(active.to_csv(stats, list(stats[0])), encoding="utf-8")

    cols = ["ats", "seed_boards", "http_200", "http_404", "other_fail", "too_large",
            f"pct_parsed_lt_{a.min_jobs}", "eligible", "tracked", "jobs_all_parsed", "pct_jobs_tracked"]
    print()
    print("  ".join(f"{c:>12}" for c in cols))
    for s in stats:
        print("  ".join(f"{str(s[c]):>12}" for c in cols))
    print(f"\nevidence written to {ev.relative_to(REPO) if ev.is_relative_to(REPO) else ev}")

    csv_text = active.to_csv(chosen, ["ats", "slug"])
    if not a.upload:
        print(f"\nDRY RUN: {len(chosen)} boards would be tracked. Re-run with --upload to activate the list.")
        return
    old = fs.read_text(a.root, "registry/active_boards.csv")
    if old is not None and old != csv_text and not a.force:
        sys.exit("registry/active_boards.csv already exists with different content. Changing the tracked list "
                 "mid-study breaks the lifecycle data; pass --force only if you really mean it.")
    dest = fs.write_text(a.root, "registry/active_boards.csv", csv_text, "text/csv")
    Path(a.copy_to).write_text(csv_text, encoding="utf-8")
    print(f"\nUPLOADED: {len(chosen)} boards -> {dest}")
    print(f"copy saved to {a.copy_to}. The collector uses the list from its next run.")


if __name__ == "__main__":
    main()

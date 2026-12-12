"""WP2: is the collector healthy? Reads only the _SUMMARY.json files (takes a few seconds).

    python scripts/check_health.py              # last 8 snapshots
    python scripts/check_health.py --n 20
    python scripts/check_health.py --evidence   # also save ALL snapshots to docs/evidence/snapshot_summaries.csv

Columns: ok = boards fetched and parsed; fail_404 = board does not exist; fail_other = timeouts, 5xx,
too_large, bad JSON; raw_mb / gz_mb = body bytes before / after gzip; secs = task run time.
Ends with WARN lines (missed schedule slots, breaker trips, drops vs the previous snapshot) or "OK".
"""

import argparse
import csv
import io
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ghostbusters.validation import health  # noqa: E402


def main(argv=None):
    try:
        from dotenv import load_dotenv
        load_dotenv(REPO / ".env")
    except ImportError:
        pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=f"gs://{os.environ.get('BUCKET', '')}")
    ap.add_argument("--n", type=int, default=8, help="how many recent snapshots to show")
    ap.add_argument("--evidence", action="store_true", help="save all snapshots to docs/evidence/")
    a = ap.parse_args(argv)
    if a.root == "gs://":
        sys.exit("set BUCKET in .env or pass --root")

    now = datetime.now(timezone.utc)
    sids = health.snapshot_ids(a.root)
    if not sids:
        sys.exit(f"no snapshots under {a.root}/raw/")
    use = sids if a.evidence else sids[-a.n:]
    rows = [health.flatten(s) for s in health.load_summaries(a.root, use)]

    shown = [r for r in rows if r["snapshot_id"] in set(sids[-a.n:])]
    print(f"{len(sids)} snapshots in total ({sids[0]} .. {sids[-1]}); now {now:%Y-%m-%d %H:%M} UTC\n")
    print(health.format_table(shown))

    if a.evidence:
        out = REPO / "docs" / "evidence" / "snapshot_summaries.csv"
        out.parent.mkdir(parents=True, exist_ok=True)
        fields = [*health.COLS, "too_large", "timeouts", "aborted", "started_at", "missing"]
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
        out.write_text(buf.getvalue(), encoding="utf-8")
        print(f"\nsaved {len(rows)} rows to docs/evidence/snapshot_summaries.csv")

    warns = health.warnings(rows, sids, now)
    print()
    if warns:
        for x in warns:
            print("WARN", x)
        print(f"\n{len(warns)} warning(s). Copy this output and send it to Claude.")
    else:
        print("OK: no problems found.")


if __name__ == "__main__":
    main()

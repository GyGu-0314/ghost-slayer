"""Save small real API responses as test fixtures (run on your own machine; needs internet).

    python scripts/fetch_fixtures.py            # all three
    python scripts/fetch_fixtures.py lever      # just one ATS

Fetches stripe (greenhouse), palantir (lever), ramp (ashby), keeps the first 5 jobs of each,
and writes tests/fixtures/<ats>_<slug>.json. These also seed sample_data/ in WP3.
Shows download progress and gives up on a full board after 45 s. For Lever it then retries
with the API's `limit=5` parameter, which returns a tiny response.
"""

import json
import os
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from ghostbusters.collector import ATS_MODULES  # noqa: E402
from ghostbusters.collector.main import make_session  # noqa: E402

BOARDS = [("greenhouse", "stripe"), ("lever", "palantir"), ("ashby", "ramp")]
N = 5
DEADLINE_S = 45


def download(session, url):
    """Stream the body with a progress line. Returns (status, bytes) or raises TimeoutError."""
    t0 = time.monotonic()
    with session.get(url, timeout=(10, 30), stream=True) as r:
        if r.status_code != 200:
            return r.status_code, b""
        buf, n, last = [], 0, t0
        for chunk in r.iter_content(1 << 14):
            buf.append(chunk)
            n += len(chunk)
            now = time.monotonic()
            if now - last >= 3:
                print(f"       ... {n / 1024:.0f} KB in {now - t0:.0f}s ({n / 1024 / (now - t0):.0f} KB/s)", flush=True)
                last = now
            if now - t0 > DEADLINE_S:
                raise TimeoutError(f"only {n / 1024:.0f} KB after {DEADLINE_S}s")
        return 200, b"".join(buf)


def main():
    try:
        from dotenv import load_dotenv
        load_dotenv(REPO / ".env")
    except ImportError:
        pass
    email = os.environ.get("CONTACT_EMAIL") or sys.exit("set CONTACT_EMAIL in .env")
    only = set(sys.argv[1:])
    out_dir = REPO / "tests" / "fixtures"
    out_dir.mkdir(parents=True, exist_ok=True)
    session = make_session(email, 2)
    ok = True
    for ats, slug in BOARDS:
        if only and ats not in only:
            continue
        mod = ATS_MODULES[ats]
        urls = [mod.board_url(slug)]
        if ats == "lever":
            urls.append(mod.board_url(slug) + f"&limit={N}")
        doc, total = None, None
        for url in urls:
            print(f"...  {ats}/{slug}: GET {url}", flush=True)
            t0 = time.monotonic()
            try:
                status, body = download(session, url)
            except Exception as e:  # noqa: BLE001
                print(f"FAIL {ats}/{slug}: {type(e).__name__}: {e}", flush=True)
                continue
            if status != 200:
                print(f"FAIL {ats}/{slug}: HTTP {status} ({time.monotonic() - t0:.0f}s)", flush=True)
                continue
            doc = json.loads(body)
            total = mod.count_jobs(doc)
            print(f"     got {len(body) / 1024:.0f} KB in {time.monotonic() - t0:.1f}s", flush=True)
            break
        if doc is None:
            ok = False
            continue
        small = mod.first_n(doc, N)
        path = out_dir / f"{ats}_{slug}.json"
        path.write_text(json.dumps(small, ensure_ascii=False, indent=1), encoding="utf-8")
        print(f"OK   {ats}/{slug}: {total} jobs in response, saved {mod.count_jobs(small)} -> "
              f"{path.relative_to(REPO)} ({path.stat().st_size / 1024:.0f} KB)", flush=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

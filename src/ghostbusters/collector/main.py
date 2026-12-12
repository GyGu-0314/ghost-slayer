"""Collector entrypoint (WP1, plan 5.1-5.2).

One run = one ATS for one snapshot. Writes
  $ROOT/raw/snapshot_id=<YYYYMMDDTHH00Z>/ats=<ats>/part-NNNN.jsonl.gz   (one row per board fetch)
  $ROOT/raw/snapshot_id=<...>/ats=<ats>/_SUMMARY.json

Examples
  python -m ghostbusters.collector.main --ats greenhouse --limit 20 --root data/raw_test
  python -m ghostbusters.collector.main --ats all --root D:\\ghost_data       (local fallback)
  (Cloud Run) BUCKET=... CONTACT_EMAIL=... CLOUD_RUN_TASK_INDEX=0..2  -> root gs://$BUCKET
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import os
import queue
import re
import sys
import threading
import time
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import requests

from ghostbusters.collector import ATS_MODULES, TASK_INDEX_TO_ATS
from ghostbusters.storage import fs

VERSION = "1.0"
SLUG_RE = re.compile(r"^[A-Za-z0-9_.\-]{1,100}$")
CONNECT_TIMEOUT = 10
READ_TIMEOUT = 60
RETRY_SLEEPS = (2, 8)          # max 2 retries
RETRY_AFTER_CAP = 60
MAX_BODY_BYTES = 100 * 1024 * 1024   # raised from 30 MB on 2026-11-11: 8 large boards exceeded it
MAX_FETCH_SECONDS = 180          # whole-request deadline (read timeout alone is per socket read)
BOARDS_PER_PART = 200
MAX_PART_BYTES = 200 * 1024 * 1024   # also flush early if a part's raw bodies get this big
REPO_SEED = Path(__file__).resolve().parents[3] / "config" / "registry" / "seed_boards.csv"


# --------------------------------------------------------------------------- helpers

def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def snapshot_id_for(ts: datetime) -> str:
    """UTC start time floored to the hour, e.g. 20261112T0600Z."""
    return ts.strftime("%Y%m%dT%H00Z")


def user_agent(email: str) -> str:
    return f"GhostSlayer-ADSP32030/{VERSION} (UChicago course project; contact: {email})"


def load_registry(root: str, ats: str):
    """Return (slugs, source). Prefer active_boards.csv, then seed_boards.csv under root, then the repo copy."""
    text, source = None, None
    for rel in ("registry/active_boards.csv", "registry/seed_boards.csv"):
        text = fs.read_text(root, rel)
        if text is not None:
            source = fs.join(root, rel)
            break
    if text is None and REPO_SEED.exists():
        text, source = REPO_SEED.read_text(encoding="utf-8"), str(REPO_SEED)
    if text is None:
        raise FileNotFoundError("no registry found (registry/active_boards.csv or seed_boards.csv)")
    slugs, seen, bad = [], set(), 0
    for row in csv.DictReader(io.StringIO(text)):
        if (row.get("ats") or "").strip().lower() != ats:
            continue
        slug = (row.get("slug") or "").strip()
        if not SLUG_RE.match(slug):
            bad += 1
            continue
        if slug not in seen:
            seen.add(slug)
            slugs.append(slug)
    if bad:
        print(f"[{ats}] skipped {bad} invalid slugs", file=sys.stderr)
    return slugs, source


# --------------------------------------------------------------------------- circuit breaker

class Breaker:
    """Limits concurrency; pauses and halves it when most recent responses are 429/403.

    Trip rule: among the last `window` requests (once at least `min_obs` are seen), more than
    half were 429 or 403 -> pause `pause_s` seconds and halve the concurrency limit.
    `max_trips` consecutive trips (no clean `window` of requests in between) -> abort.
    """

    def __init__(self, threads, window=200, min_obs=50, pause_s=120.0, max_trips=3):
        self.cv = threading.Condition()
        self.limit = threads
        self.active = 0
        self.window = deque(maxlen=window)
        self.min_obs = min_obs
        self.pause_s = pause_s
        self.max_trips = max_trips
        self.paused_until = 0.0
        self.consecutive = 0
        self.since_trip = 0
        self.trips = 0
        self.aborted = False

    def acquire(self) -> bool:
        with self.cv:
            while True:
                if self.aborted:
                    return False
                now = time.monotonic()
                if now < self.paused_until:
                    self.cv.wait(self.paused_until - now)
                    continue
                if self.active < self.limit:
                    self.active += 1
                    return True
                self.cv.wait(1.0)

    def release(self, status):
        with self.cv:
            self.active -= 1
            self.window.append(status in (429, 403))
            self.since_trip += 1
            if self.consecutive and self.since_trip >= self.window.maxlen:
                self.consecutive = 0
            if len(self.window) >= self.min_obs and 2 * sum(self.window) > len(self.window):
                self.trips += 1
                self.consecutive += 1
                self.since_trip = 0
                self.window.clear()
                if self.consecutive >= self.max_trips:
                    self.aborted = True
                    print("circuit breaker: 3 consecutive trips, aborting", file=sys.stderr)
                else:
                    self.limit = max(1, self.limit // 2)
                    self.paused_until = time.monotonic() + self.pause_s
                    print(f"circuit breaker: pause {self.pause_s}s, threads -> {self.limit}", file=sys.stderr)
            self.cv.notify_all()


# --------------------------------------------------------------------------- fetching

class TooSlow(Exception):
    pass


def _read_capped(resp, cap, deadline=None):
    """Read the body; return (bytes or None if too large, n_bytes_seen). Raises TooSlow past deadline."""
    cl = resp.headers.get("Content-Length")
    if cl and cl.isdigit() and int(cl) > cap:
        return None, int(cl)
    buf, n = [], 0
    for chunk in resp.iter_content(1 << 16):
        if deadline is not None and time.monotonic() > deadline:
            raise TooSlow()
        if not chunk:
            continue
        n += len(chunk)
        if n > cap:
            return None, n
        buf.append(chunk)
    return b"".join(buf), n


def _retry_wait(resp, attempt):
    base = RETRY_SLEEPS[attempt]
    ra = resp.headers.get("Retry-After") if resp is not None else None
    if ra and ra.strip().isdigit():
        return min(max(base, int(ra.strip())), RETRY_AFTER_CAP)
    return base


def fetch_board(session, mod, slug, snapshot_id, breaker, sleep=time.sleep, max_body=MAX_BODY_BYTES):
    """Fetch one board with retries. Always returns a raw row (plan 5.2), or None if aborted."""
    url = mod.board_url(slug)
    t0 = time.monotonic()
    status, error, body, nbytes, n_jobs = None, None, None, None, None
    for attempt in range(len(RETRY_SLEEPS) + 1):
        if not breaker.acquire():
            return None
        resp, retryable = None, False
        status, error, body, nbytes = None, None, None, None
        try:
            resp = session.get(url, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT), stream=True)
            status = resp.status_code
            if status == 200:
                raw, nbytes = _read_capped(resp, max_body, time.monotonic() + MAX_FETCH_SECONDS)
                if raw is None:
                    error = "too_large"
                else:
                    body = raw.decode("utf-8", errors="replace")
            else:
                error = f"http_{status}"
                retryable = status == 429 or status >= 500
        except (requests.Timeout, TooSlow):
            error, retryable = "timeout", True
        except requests.ConnectionError:
            error, retryable = "connection_error", True
        except Exception as e:  # noqa: BLE001 - never let one board kill the run
            error = f"exception:{type(e).__name__}"
        finally:
            if resp is not None:
                resp.close()
            breaker.release(status)
        if not retryable or attempt == len(RETRY_SLEEPS):
            break
        sleep(_retry_wait(resp, attempt))

    if body is not None:
        try:
            n_jobs = mod.count_jobs(json.loads(body))
        except Exception:  # noqa: BLE001
            error = "bad_json"
    return {
        "snapshot_id": snapshot_id,
        "ats": mod.ATS,
        "slug": slug,
        "fetched_at": iso(utcnow()),
        "http_status": status,
        "elapsed_ms": int((time.monotonic() - t0) * 1000),
        "bytes": nbytes,
        "n_jobs": n_jobs,
        "error": error,
        "body": body,
    }


def make_session(email, pool):
    s = requests.Session()
    s.headers.update({"User-Agent": user_agent(email), "Accept": "application/json"})
    adapter = requests.adapters.HTTPAdapter(pool_connections=pool, pool_maxsize=pool, max_retries=0)
    s.mount("https://", adapter)
    return s


# --------------------------------------------------------------------------- writing

class PartWriter:
    def __init__(self, root, prefix):
        self.root, self.prefix = root, prefix
        self.rows, self.raw_bytes = [], 0
        self.n_parts, self.gz_bytes = 0, 0

    def add(self, row):
        self.rows.append(row)
        self.raw_bytes += len(row["body"] or "")
        if len(self.rows) >= BOARDS_PER_PART or self.raw_bytes >= MAX_PART_BYTES:
            self.flush()

    def flush(self):
        if not self.rows:
            return
        bio = io.BytesIO()
        with gzip.GzipFile(fileobj=bio, mode="wb", compresslevel=6, mtime=0) as gz:
            for r in self.rows:
                gz.write(json.dumps(r, ensure_ascii=False).encode("utf-8"))
                gz.write(b"\n")
        data = bio.getvalue()
        fs.write_bytes(self.root, f"{self.prefix}/part-{self.n_parts:04d}.jsonl.gz", data, "application/gzip")
        self.n_parts += 1
        self.gz_bytes += len(data)
        self.rows, self.raw_bytes = [], 0


# --------------------------------------------------------------------------- run

def run_ats(ats, root, email, snapshot_id, limit=None, threads=None, session=None,
            sleep=time.sleep, breaker=None, max_body=MAX_BODY_BYTES):
    mod = ATS_MODULES[ats]
    slugs, source = load_registry(root, ats)
    if limit:
        slugs = slugs[:limit]
    threads = threads or mod.THREADS
    session = session or make_session(email, threads)
    breaker = breaker or Breaker(threads)
    prefix = f"raw/snapshot_id={snapshot_id}/ats={ats}"
    started = utcnow()
    t0 = time.monotonic()
    print(f"[{ats}] snapshot {snapshot_id}: {len(slugs)} boards from {source}, {threads} threads -> {fs.join(root, prefix)}")

    q: queue.Queue = queue.Queue(maxsize=threads * 4)  # bounded: bodies are written as they arrive

    def work(slug):
        try:
            row = fetch_board(session, mod, slug, snapshot_id, breaker, sleep=sleep, max_body=max_body)
        except Exception as e:  # noqa: BLE001
            row = {"snapshot_id": snapshot_id, "ats": ats, "slug": slug, "fetched_at": iso(utcnow()),
                   "http_status": None, "elapsed_ms": None, "bytes": None, "n_jobs": None,
                   "error": f"exception:{type(e).__name__}", "body": None}
        q.put(row)

    writer = PartWriter(root, prefix)
    status_counts, error_counts = Counter(), Counter()
    n_jobs_total = bytes_total = n_written = n_ok = 0
    with ThreadPoolExecutor(max_workers=threads) as ex:
        for s in slugs:
            ex.submit(work, s)
        for i in range(len(slugs)):
            row = q.get()
            if row is None:          # aborted before fetching
                continue
            writer.add(row)
            n_written += 1
            status_counts[str(row["http_status"])] += 1
            if row["error"]:
                error_counts[row["error"].split(":")[0]] += 1
            if row["n_jobs"] is not None:
                n_ok += 1
                n_jobs_total += row["n_jobs"]
            bytes_total += row["bytes"] or 0
            if (i + 1) % 500 == 0:
                print(f"[{ats}] {i + 1}/{len(slugs)} done, {n_jobs_total} jobs so far")
    writer.flush()

    summary = {
        "snapshot_id": snapshot_id,
        "ats": ats,
        "collector_version": VERSION,
        "registry_source": source,
        "started_at": iso(started),
        "finished_at": iso(utcnow()),
        "elapsed_s": round(time.monotonic() - t0, 1),
        "threads": threads,
        "n_boards": len(slugs),
        "n_rows_written": n_written,
        "n_boards_ok": n_ok,
        "n_jobs_total": n_jobs_total,
        "bytes_total": bytes_total,
        "gz_bytes_total": writer.gz_bytes,
        "n_parts": writer.n_parts,
        "status_counts": dict(status_counts),
        "error_counts": dict(error_counts),
        "breaker_trips": breaker.trips,
        "aborted": breaker.aborted,
    }
    fs.write_text(root, f"{prefix}/_SUMMARY.json", json.dumps(summary, indent=2), "application/json")
    print(f"[{ats}] done: {n_ok}/{len(slugs)} ok, {n_jobs_total} jobs, "
          f"{bytes_total / 1e6:.1f} MB raw, {writer.gz_bytes / 1e6:.1f} MB gz, {summary['elapsed_s']}s")
    return summary


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Ghost Slayer job-board collector")
    p.add_argument("--ats", choices=[*ATS_MODULES, "all"],
                   help="which ATS to collect (default: from CLOUD_RUN_TASK_INDEX)")
    p.add_argument("--root", help="output root: local dir or gs://bucket (default: gs://$BUCKET)")
    p.add_argument("--limit", type=int, help="only the first N boards (for testing)")
    p.add_argument("--snapshot-id", help="override snapshot id (default: now floored to the hour, UTC)")
    return p.parse_args(argv)


def load_env_file(path=".env"):
    """Load ./.env from the current directory only (never search parent folders)."""
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    if os.path.isfile(path):
        load_dotenv(path, override=False)


def main(argv=None):
    args = parse_args(argv)
    load_env_file()

    ats = args.ats
    if not ats:
        idx = os.environ.get("CLOUD_RUN_TASK_INDEX")
        if idx is None:
            sys.exit("error: pass --ats or set CLOUD_RUN_TASK_INDEX")
        ats = TASK_INDEX_TO_ATS[int(idx)]
    root = args.root or (f"gs://{os.environ['BUCKET']}" if os.environ.get("BUCKET") else None)
    if not root:
        sys.exit("error: pass --root or set BUCKET")
    email = os.environ.get("CONTACT_EMAIL")
    if not email:
        sys.exit("error: set CONTACT_EMAIL (in .env locally, env var on Cloud Run)")
    snapshot_id = args.snapshot_id or snapshot_id_for(utcnow())

    targets = list(ATS_MODULES) if ats == "all" else [ats]
    aborted = False
    for a in targets:
        s = run_ats(a, root, email, snapshot_id, limit=args.limit)
        aborted = aborted or s["aborted"]
    if aborted:
        sys.exit(2)


if __name__ == "__main__":
    main()

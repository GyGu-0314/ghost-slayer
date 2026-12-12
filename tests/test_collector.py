"""Offline tests for the WP1 collector (no network: HTTP is faked)."""

import gzip
import json
import os
import threading
from datetime import datetime, timezone
from pathlib import Path

import pytest
import requests

from ghostbusters.collector import ATS_MODULES, ashby, greenhouse, lever
from ghostbusters.collector import main as col

FIXTURES = Path(__file__).parent / "fixtures"


# ----------------------------------------------------------------------------- fakes

class FakeResp:
    def __init__(self, status, body=b"", headers=None):
        self.status_code = status
        self._body = body if isinstance(body, bytes) else body.encode()
        self.headers = headers or {}

    def iter_content(self, n):
        for i in range(0, len(self._body), n):
            yield self._body[i:i + n]

    def close(self):
        pass


class FakeSession:
    """routes: slug -> list of responses (or exceptions), consumed in order; last one repeats."""

    def __init__(self, routes):
        self.routes = {k: list(v) for k, v in routes.items()}
        self.calls = {}
        self.lock = threading.Lock()

    def get(self, url, timeout=None, stream=None):
        slug = next(s for s in self.routes if f"/{s}/" in url or f"/{s}?" in url or url.endswith(f"/{s}"))
        with self.lock:
            self.calls[slug] = self.calls.get(slug, 0) + 1
            seq = self.routes[slug]
            item = seq.pop(0) if len(seq) > 1 else seq[0]
        if isinstance(item, Exception):
            raise item
        return item


def gh_body(n):
    return json.dumps({"jobs": [{"id": i, "title": f"Job {i}"} for i in range(n)], "meta": {"total": n}})


def no_sleep(_):
    pass


def write_registry(root, rows, name="seed_boards.csv"):
    p = Path(root) / "registry" / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("ats,slug\n" + "".join(f"{a},{s}\n" for a, s in rows), encoding="utf-8")


def read_parts(root, snapshot_id, ats):
    d = Path(root) / "raw" / f"snapshot_id={snapshot_id}" / f"ats={ats}"
    rows = []
    for p in sorted(d.glob("part-*.jsonl.gz")):
        with gzip.open(p, "rt", encoding="utf-8") as f:
            rows += [json.loads(line) for line in f]
    return d, rows


# ----------------------------------------------------------------------------- unit tests

def test_snapshot_id_floors_to_hour():
    ts = datetime(2026, 11, 12, 6, 12, 31, tzinfo=timezone.utc)
    assert col.snapshot_id_for(ts) == "20261112T0600Z"


def test_user_agent_has_contact():
    assert col.user_agent("a@b.edu") == "GhostSlayer-ADSP32030/1.0 (UChicago course project; contact: a@b.edu)"


def test_urls():
    assert greenhouse.board_url("stripe") == \
        "https://boards-api.greenhouse.io/v1/boards/stripe/jobs?content=true&pay_transparency=true"
    assert lever.board_url("palantir") == "https://api.lever.co/v0/postings/palantir?mode=json"
    assert ashby.board_url("ramp") == "https://api.ashbyhq.com/posting-api/job-board/ramp?includeCompensation=true"


def test_count_jobs_shapes():
    assert greenhouse.count_jobs({"jobs": [1, 2]}) == 2
    assert lever.count_jobs([1, 2, 3]) == 3
    assert ashby.count_jobs({"apiVersion": "1", "jobs": []}) == 0
    with pytest.raises(ValueError):
        lever.count_jobs({"jobs": []})
    with pytest.raises(ValueError):
        greenhouse.count_jobs([])


@pytest.mark.parametrize("ats,slug", [("greenhouse", "stripe"), ("lever", "palantir"), ("ashby", "ramp")])
def test_real_fixtures_parse(ats, slug):
    p = FIXTURES / f"{ats}_{slug}.json"
    if not p.exists():
        pytest.skip("run scripts/fetch_fixtures.py first")
    assert ATS_MODULES[ats].count_jobs(json.loads(p.read_text(encoding="utf-8"))) == 5


def test_registry_prefers_active_and_validates_slugs(tmp_path):
    write_registry(tmp_path, [("greenhouse", "a"), ("greenhouse", "b"), ("lever", "c")])
    slugs, src = col.load_registry(str(tmp_path), "greenhouse")
    assert slugs == ["a", "b"] and src.endswith("seed_boards.csv")
    write_registry(tmp_path, [("greenhouse", "x"), ("greenhouse", "bad slug!"), ("greenhouse", "x")],
                   name="active_boards.csv")
    slugs, src = col.load_registry(str(tmp_path), "greenhouse")
    assert slugs == ["x"] and src.endswith("active_boards.csv")


def test_registry_falls_back_to_repo_seed(tmp_path):
    slugs, src = col.load_registry(str(tmp_path), "ashby")
    assert len(slugs) > 1000 and src.endswith("seed_boards.csv")


# ----------------------------------------------------------------------------- fetch_board

def fetch(routes, slug="s", **kw):
    sess = FakeSession(routes)
    row = col.fetch_board(sess, greenhouse, slug, "20261112T0600Z", col.Breaker(4), sleep=no_sleep, **kw)
    return row, sess


def test_ok_row_shape():
    row, sess = fetch({"s": [FakeResp(200, gh_body(3))]})
    assert list(row) == ["snapshot_id", "ats", "slug", "fetched_at", "http_status", "elapsed_ms",
                         "bytes", "n_jobs", "error", "body"]
    assert row["http_status"] == 200 and row["n_jobs"] == 3 and row["error"] is None
    assert row["bytes"] == len(gh_body(3)) and json.loads(row["body"])["meta"]["total"] == 3
    assert sess.calls["s"] == 1


def test_404_not_retried():
    row, sess = fetch({"s": [FakeResp(404, "not found")]})
    assert sess.calls["s"] == 1
    assert row["http_status"] == 404 and row["body"] is None and row["n_jobs"] is None
    assert row["error"] == "http_404"


def test_429_then_ok_retries():
    row, sess = fetch({"s": [FakeResp(429, headers={"Retry-After": "5"}), FakeResp(200, gh_body(1))]})
    assert sess.calls["s"] == 2 and row["n_jobs"] == 1 and row["error"] is None


def test_retry_after_is_capped():
    assert col._retry_wait(FakeResp(429, headers={"Retry-After": "999"}), 0) == 60
    assert col._retry_wait(FakeResp(503), 1) == 8


def test_500_gives_up_after_two_retries():
    row, sess = fetch({"s": [FakeResp(500)]})
    assert sess.calls["s"] == 3 and row["http_status"] == 500 and row["error"] == "http_500"


def test_timeout_retried_then_null_status():
    row, sess = fetch({"s": [requests.Timeout()]})
    assert sess.calls["s"] == 3 and row["http_status"] is None and row["error"] == "timeout"


def test_too_large():
    row, _ = fetch({"s": [FakeResp(200, gh_body(50))]}, max_body=100)
    assert row["error"] == "too_large" and row["body"] is None and row["n_jobs"] is None


def test_too_large_by_content_length():
    row, _ = fetch({"s": [FakeResp(200, "{}", headers={"Content-Length": str(140 * 2**20)})]})
    assert row["error"] == "too_large" and row["bytes"] == 140 * 2**20


def test_whole_request_deadline(monkeypatch):
    monkeypatch.setattr(col, "MAX_FETCH_SECONDS", -1)   # already past the deadline
    row, sess = fetch({"s": [FakeResp(200, gh_body(3))]})
    assert row["error"] == "timeout" and row["body"] is None and sess.calls["s"] == 3


def test_bad_json():
    row, _ = fetch({"s": [FakeResp(200, "<html>oops</html>")]})
    assert row["error"] == "bad_json" and row["n_jobs"] is None and row["body"] == "<html>oops</html>"


# ----------------------------------------------------------------------------- breaker

def test_breaker_trips_pauses_and_halves():
    b = col.Breaker(8, window=20, min_obs=10, pause_s=0.01)
    for _ in range(10):
        assert b.acquire()
        b.release(429)
    assert b.trips == 1 and b.limit == 4 and not b.aborted


def test_breaker_aborts_after_three_consecutive_trips():
    b = col.Breaker(8, window=20, min_obs=10, pause_s=0.0)
    for _ in range(30):
        if not b.acquire():
            break
        b.release(403)
    assert b.aborted and b.trips == 3
    assert b.acquire() is False


def test_breaker_resets_after_clean_window():
    b = col.Breaker(8, window=20, min_obs=10, pause_s=0.0)
    for status in [429] * 10 + [200] * 20 + [429] * 11 + [200] * 20 + [429] * 11:
        assert b.acquire()
        b.release(status)
    assert b.trips == 3 and not b.aborted


# ----------------------------------------------------------------------------- end to end

def test_run_ats_writes_parts_and_summary(tmp_path, monkeypatch):
    monkeypatch.setattr(col, "BOARDS_PER_PART", 4)
    slugs = [f"b{i}" for i in range(10)]
    write_registry(tmp_path, [("greenhouse", s) for s in slugs] + [("lever", "other")])
    routes = {s: [FakeResp(200, gh_body(i))] for i, s in enumerate(slugs)}
    routes["b3"] = [FakeResp(404)]
    routes["b7"] = [FakeResp(503), FakeResp(200, gh_body(2))]
    sess = FakeSession(routes)
    s = col.run_ats("greenhouse", str(tmp_path), "a@b.edu", "20261112T0600Z",
                    session=sess, sleep=no_sleep, threads=3)

    d, rows = read_parts(tmp_path, "20261112T0600Z", "greenhouse")
    assert sorted(p.name for p in d.glob("part-*")) == ["part-0000.jsonl.gz", "part-0001.jsonl.gz",
                                                         "part-0002.jsonl.gz"]
    assert sorted(r["slug"] for r in rows) == sorted(slugs)          # failed fetches still get a row
    by = {r["slug"]: r for r in rows}
    assert by["b3"]["http_status"] == 404 and by["b3"]["body"] is None
    assert by["b7"]["n_jobs"] == 2

    summ = json.loads((d / "_SUMMARY.json").read_text())
    assert summ == s
    expected_jobs = sum(range(10)) - 3 - 7 + 2
    assert summ["n_boards"] == 10 and summ["n_boards_ok"] == 9 and summ["n_jobs_total"] == expected_jobs
    assert summ["status_counts"] == {"200": 9, "404": 1} and summ["n_parts"] == 3
    assert summ["n_jobs_total"] == sum(r["n_jobs"] or 0 for r in rows)   # C3-style reconciliation
    assert not summ["aborted"]


def test_run_ats_limit(tmp_path):
    write_registry(tmp_path, [("lever", f"l{i}") for i in range(5)])
    sess = FakeSession({f"l{i}": [FakeResp(200, "[1,2]")] for i in range(5)})
    s = col.run_ats("lever", str(tmp_path), "a@b.edu", "20261112T0600Z", limit=2, session=sess, sleep=no_sleep)
    assert s["n_boards"] == 2 and s["n_jobs_total"] == 4


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    """Safety net: no test may build a real HTTP session or read the repo's .env."""
    def boom(*a, **k):
        raise AssertionError("test tried to open a real HTTP session")
    monkeypatch.setattr(col, "make_session", boom)
    monkeypatch.setattr(col, "load_env_file", lambda *a, **k: None)


def test_main_requires_email(tmp_path, monkeypatch):
    monkeypatch.delenv("CONTACT_EMAIL", raising=False)
    monkeypatch.setattr(col, "run_ats", lambda *a, **k: pytest.fail("run_ats must not be called"))
    with pytest.raises(SystemExit):
        col.main(["--ats", "lever", "--root", str(tmp_path)])


def test_env_file_only_from_cwd(tmp_path, monkeypatch):
    monkeypatch.undo()  # use the real load_env_file
    monkeypatch.delenv("CONTACT_EMAIL", raising=False)
    monkeypatch.chdir(tmp_path)
    col.load_env_file()
    assert "CONTACT_EMAIL" not in os.environ      # repo .env (a parent folder) is NOT picked up
    (tmp_path / ".env").write_text("CONTACT_EMAIL=x@y.edu\n", encoding="utf-8")
    col.load_env_file()
    assert os.environ.pop("CONTACT_EMAIL") == "x@y.edu"


def test_main_task_index_selects_ats(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setenv("CLOUD_RUN_TASK_INDEX", "2")
    monkeypatch.setenv("CONTACT_EMAIL", "a@b.edu")
    monkeypatch.setattr(col, "run_ats", lambda ats, *a, **k: seen.append(ats) or {"aborted": False})
    col.main(["--root", str(tmp_path)])
    assert seen == ["ashby"]

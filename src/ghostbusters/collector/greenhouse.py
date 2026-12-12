"""Greenhouse public Job Board API (plan 5.3)."""

ATS = "greenhouse"
THREADS = 12
URL = "https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true&pay_transparency=true"


def board_url(slug: str) -> str:
    return URL.format(slug=slug)


def count_jobs(doc) -> int:
    """Response is {"jobs": [...], "meta": {...}}."""
    jobs = doc.get("jobs") if isinstance(doc, dict) else None
    if not isinstance(jobs, list):
        raise ValueError("greenhouse: no 'jobs' list")
    return len(jobs)


def first_n(doc, n: int):
    """Trim a response to its first n jobs (used for test fixtures)."""
    out = dict(doc)
    out["jobs"] = doc["jobs"][:n]
    return out

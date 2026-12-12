"""Ashby public Job Posting API (plan 5.3)."""

ATS = "ashby"
THREADS = 4
URL = "https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true"


def board_url(slug: str) -> str:
    return URL.format(slug=slug)


def count_jobs(doc) -> int:
    """Response is {"apiVersion": ..., "jobs": [...]}."""
    jobs = doc.get("jobs") if isinstance(doc, dict) else None
    if not isinstance(jobs, list):
        raise ValueError("ashby: no 'jobs' list")
    return len(jobs)


def first_n(doc, n: int):
    out = dict(doc)
    out["jobs"] = doc["jobs"][:n]
    return out

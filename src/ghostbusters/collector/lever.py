"""Lever public Postings API (plan 5.3). Top-level JSON is an array."""

ATS = "lever"
THREADS = 8
URL = "https://api.lever.co/v0/postings/{slug}?mode=json"


def board_url(slug: str) -> str:
    return URL.format(slug=slug)


def count_jobs(doc) -> int:
    if not isinstance(doc, list):
        raise ValueError("lever: top level is not a list")
    return len(doc)


def first_n(doc, n: int):
    return doc[:n]

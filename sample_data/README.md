# sample_data

Six hand-made snapshots built from the three test fixtures (Stripe on Greenhouse, Palantir on Lever,
Ramp on Ashby; 5 postings each). Same layout and row format as the real bucket, so every job runs on it
with `--root sample_data` (copy it first: the jobs write `silver/`, `checkpoints/` and `gold/` next to `raw/`).

Regenerate with `python scripts/make_sample_data.py`. Snapshots s1..s6 = `20261102T0000Z` .. `20261103T0600Z`, every 6 h.

| Board | Posting (fixture index) | Listed in | Expected result |
|---|---|---|---|
| greenhouse/stripe | 0 | s1–s6 | control |
| | 1 | s1–s3 | CLOSED (absent in s4–s6) |
| | 2 | all but s3 | one-snapshot gap → merged, no event |
| | 3 | s1–s6 | DATE_RESET at s4 (`first_published` +3 days, same content) |
| | 4 | s1, s2, s5, s6 | REOPENED at s5 (absent 2 snapshots) |
| greenhouse/ghost-404-co | — | — | HTTP 404 every time (fetch_log only) |
| lever/palantir | — | s4 fetch fails (HTTP 503) | no posting may close because of s4 |
| | 0, 2, 3 | all successful | control |
| | 1 | s1, s2 | CLOSED (absent in s3, s5, s6) |
| | 4 | s1–s5 | absent only in the last snapshot → CLOSED_UNCONFIRMED |
| ashby/ramp | 0, 3, 4 | s1–s6 | control |
| | 1 | s1, s2 | CLOSED; reposted as the new posting below |
| | 2 | s1–s6 | CONTENT_CHANGED at s5 |
| | new id `9e0c7a52-…-000000000001` | s4–s6 | OPENED at s4; repost of index 1 (same title, location, text) |

Row counts: 24 fetch_log rows, 74 posting_obs rows (greenhouse 24, lever 21, ashby 29).

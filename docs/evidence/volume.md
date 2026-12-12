# Data volume (measured)

Slides use only the numbers on this page. Sources: `registry_stats.csv` and `board_sizes_20261111T0300Z.csv`
(from `scripts/build_active_registry.py`), and `snapshot_summaries.csv` (all `_SUMMARY.json` files, saved by
`scripts/check_health.py --evidence` on 2026-12-11 18:24 UTC). Final numbers use the **121 snapshots up to the freeze
`20261211T0000Z`** (4 full-registry + 117 tracked); the collector kept running for the demo.
MB/GB are decimal (10^6 / 10^9 bytes). "Raw" = API response bodies as received; "gz" = stored files.

## 1. Registry: seed → tracked

| | Greenhouse | Lever | Ashby | Total |
|---|---|---|---|---|
| Seed boards (`config/registry/seed_boards.csv`) | 8,333 | 4,368 | 3,161 | 15,862 |
| HTTP 200 in first snapshot `20261111T0300Z` | 5,063 | 1,886 | 2,371 | 9,320 |
| HTTP 404 (board does not exist) | 3,270 | 2,482 | 790 | 6,542 |
| Parsed boards with < 20 postings | 72.0% | 77.4% | 78.4% | 74.8% |
| Eligible (200 and ≥ 20 postings, or too large to store) | 1,418 | 429 | 512 | 2,359 |
| **Tracked** (`registry/active_boards.csv`; under the 3,000 cap, so no sampling) | **1,418** | **429** | **512** | **2,359** |
| Share of first-snapshot postings on tracked boards | 86.1% | 84.4% | 71.9% | 83.3% |

The 8 boards too large for the first snapshot's 30 MB cap are tracked and not in the 83.3% (their counts were
unknown then). From `20261111T0600Z` on, with the 100 MB cap, they were fetched in full.

## 2. One snapshot

| | Postings | Raw | gz | Run time (3 tasks in parallel) |
|---|---|---|---|---|
| First full snapshot `20261111T0300Z` (15,862 boards, 30 MB cap) | 234,735 | 3.58 GB | 330 MB | 77–264 s |
| Full snapshot `20261111T0600Z` (15,862 boards, 100 MB cap) | 260,953 | 3.62 GB | 349 MB | 69–335 s |
| Tracked snapshot, mean of 117 (`20261112T0000Z` … `20261211T0000Z`) | 216,296 (206,755–221,920) | 2.99 GB | 271 MB | 21–214 s |

The tracked list cut requests 6.7× (15,862 → 2,359) but bytes per snapshot only 17% (3.62 → 2.99 GB):
the big boards hold most of the data. All 121 snapshots: 0 missing summaries, 0 missed schedule slots, 0 circuit-breaker
trips; non-404 failures in 11 snapshots (at most 12 Greenhouse boards, < 1%, transient; a failed fetch cannot close
postings). Boards returning 404 grew from 0 to 23 (17 gh / 2 lever / 4 ashby) by the freeze (`GONE` in gold).

## 3. Rate and total (measured, up to the freeze)

| | Raw | gz |
|---|---|---|
| Per day (4 tracked snapshots) | 12.0 GB | 1.08 GB |
| Whole window, 121 snapshots `20261111T0300Z` … `20261211T0000Z` (30 days) | **364.5 GB** | **33.0 GB** |
| Postings parsed (sum of `n_jobs`) | 26,325,306 | = `posting_obs` rows (C3) |

## 4. Why this is "big data" for the course rule

- It is a live stream: a new snapshot lands every 6 hours (Cloud Scheduler → Cloud Run), and Spark Structured
  Streaming picks up only the new files each run (checkpointed file source).
- About 12 GB of raw JSON per day and 364 GB over the 30-day window (26.3M posting observations): every posting body must be parsed
  and hashed in each snapshot to detect closings, reposts and date resets.

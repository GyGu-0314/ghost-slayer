# Performance

Cluster for every Spark number: Dataproc 2.2, 1 master + 3 workers e2-standard-2 (8 vCPU = trial cap), 70 GB pd-ssd.
Sources: `progress_log.md` (batch log lines of each run), `scoring_summary.csv`, `ask_twice.csv`, `perf_mongo.csv`.

## 1. Same question on raw JSON vs on Parquet

| Layer | Size (121 snapshots) | Cost to answer "share of postings 90+ days old" |
|---|---|---|
| raw JSON (`raw/`) | 364.5 GB raw / 33.0 GB gz | every posting body must be parsed: ≈ 2–2.7 min of cluster time per tracked snapshot (§2) ⇒ ≈ 5 h for 121 snapshots |
| silver Parquet (`posting_obs`) | 26,325,306 rows | one columnar scan on the cluster (minutes) |
| gold Parquet (star schema) | 58 MB, 323,077 postings | **0.02 s** in DuckDB on a laptop (C1 query) |

Not a like-for-like timing of one query on raw: the point is that the expensive parse happens once, in Spark, and every
later question runs on a 58 MB columnar file.

## 2. Streaming job (bronze → silver), final run 2026-12-11

| | Value |
|---|---|
| Batches / rows | 47 batches, 84,924 board rows, 7,662,768 posting rows (batches 134–180) |
| Tracked batch (12 files ≈ 2 snapshots, 165–176k postings) | 246–330 s: posting_obs 214–240 s, posting_content 12–76 s, fetch_log 5–10 s |
| Whole backlog run 2026-12-02 | 91 batches, 14,995,610 posting rows, 6.9 h |
| Workflow 2026-12-11 (stream + check + gold, server-side) | 01:37–07:18 UTC = 5 h 41 min |
| build_gold | 5,381 s (≈ 90 min) for 121 snapshots / 323,077 postings (lookups 668 s); 69 min for 85 snapshots |

Fixes that made this possible (before → after):

| Problem | Fix | Effect |
|---|---|---|
| Default pd-standard disks ≈ 6 MB/s; shuffles stalled | pd-ssd 70 GB per node | batches stop stalling |
| Jackson rejects JSON strings > 20M chars → 13 large boards silently null | `from_json` with `maxStringLen` + head-only parse | 0 lost rows (C3 diff 0) |
| Checkpoint pinned 1,000 shuffle partitions → 1,000 tiny files per batch | explicit `repartition(8)` before dedup | posting_content 490 s → 13–18 s per batch |
| `--max-age 4h` cut long backlog runs | one server-side Dataproc workflow (`infra/15_offline_run.ps1`) | 15.0M rows in one unattended run |

## 3. MongoDB: index vs collection scan (`perf_mongo.csv`)

`postings.find({company_key: 'lever:latitudeinc'})`, `explain("executionStats")` on Atlas M0:

| Plan | nReturned | totalDocsExamined | totalKeysExamined | executionTimeMillis |
|---|---|---|---|---|
| index `postings.company_key` | 314 | 314 | 314 | 0 |
| forced collection scan (`hint $natural`) | 314 | 297,174 | 0 | 207 |

## 4. DuckDB scoring and ask it twice

| | Time |
|---|---|
| `sql/signals.sql` + `sql/ghost_index.sql` (all signals, percentiles, GI, leaderboards) on 297,174 postings | 0.52 s |
| C1 both questions: DuckDB SQL on local Parquet | 0.02 s |
| C1 both questions: MQL on Atlas M0 (includes network round trips) | 0.58 s |

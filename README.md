# Ghost Slayer

ADSP 32030 Scalable Data Systems, Autumn 2026, final project (Gaoyuan Gu).

Ghost Slayer reads the public job boards of 2,359 employers every six hours. From those snapshots it rebuilds the
history of every posting, measures ghost-job behavior per employer, and combines it into a Ghost Index (0–100).

- Slides: [`docs/final/ghostslayer_final.pdf`](docs/final/ghostslayer_final.pdf)
- Claude + MCP questions and their MQL checks: [`docs/final/mcp_demo.md`](docs/final/mcp_demo.md)
- Checks and performance: [`docs/evidence/checks.md`](docs/evidence/checks.md), [`docs/evidence/performance.md`](docs/evidence/performance.md)

## The problem

Job seekers cannot tell which open listings are real hires. Some postings stay online for months, some are taken
down and posted again as new, and some get a new date while the text stays the same. Every job seeker is affected.
People who apply at volume, such as new graduates, lose the most.

Hiring software scores applicants. Ghost Slayer scores the employers, using only what their own public job boards
show. With a rating like this, seekers can see where an application is worth sending, job sites and review platforms
can license the rating, and career advisors can base their advice on data.

## Architecture

![Architecture](docs/architecture.png)

| Step | Tool | What it does |
|---|---|---|
| Ingest | Cloud Scheduler + Cloud Run | Every 6 h, one Cloud Run task per ATS fetches every tracked board and writes one row per board fetch. |
| Store (bronze) | Cloud Storage | `raw/snapshot_id=<YYYYMMDDTHH00Z>/ats=<ats>/part-NNNN.jsonl.gz` plus a `_SUMMARY.json`. Never changed, so everything can be replayed. |
| Transform | **Spark Structured Streaming** on Dataproc | Reads only new raw files and writes silver Parquet: one row per posting per snapshot (`posting_obs`), plus `fetch_log` and `posting_content`. |
| Transform | **Spark SQL** on Dataproc (`build_gold`) | Gaps-and-islands over successful snapshots builds the gold star schema: one row per posting for its whole life, and its events. |
| Query | **DuckDB** | EDA notebook, `sql/signals.sql` and `sql/ghost_index.sql` on the gold Parquet. Scoring all companies takes about 0.5 s on a laptop. |
| Serve | **MongoDB Atlas + Atlas Search** | One document per scored company with its signals, GI, tier and an embedded `evidence` array; a `postings` collection; search by company name and posting title. |
| Serve / AI | **Claude + MongoDB MCP server** (read-only) | Questions in English over Atlas. Every answer was re-computed in MQL (`scripts/mcp_checks.py`): 5 of 5 match. |

Bold = class tools (four used). Cloud Run and Cloud Scheduler are glue.

Why each store fits:

- **Parquet + DuckDB** for analysis: questions scan a few columns over hundreds of thousands of postings. Gold is
  58 MB and fits on a laptop; the raw JSON (364 GB) does not.
- **MongoDB Atlas** for serving: a company profile is read as one unit, so its evidence postings are embedded in the
  company document. Atlas Search handles the name lookup. Total data size 170 MB, inside the free M0 tier.
- **Spark on Dataproc** for the heavy part: parsing 26.3 million posting observations of nested JSON. The cluster is
  1 master + 3 workers (e2-standard-2), so the work is spread out over several machines.

### Data model (gold)

| Table | One row is | Used for |
|---|---|---|
| `fact_posting` | one posting over its whole life (first/last seen, status, age, pay, state) | S1, S4, all counts |
| `fact_event` | one change: OPENED, CLOSED, REOPENED, CONTENT_CHANGED, DATE_RESET, BOARD_WIPE | S2, S3, close rates |
| `fact_snapshot` | one run × ATS: boards fetched, failures, jobs | health checks |
| `dim_company` | one board = the employer that is scored; `board_status` ACTIVE / FAILING / GONE / EMPTIED | exclusions, grouping |
| `dim_role` | job family × seniority from the title (`config/title_rules.yaml`) | stale share by family |
| `dim_jurisdiction` | state and pay-law date (`config/pay_laws.csv`) | S4 |
| `dim_date` | calendar day | time series |

A posting is CLOSED after it is missing from two successful snapshots in a row. One missing snapshot is treated as
flicker. A failed fetch has no sequence number, so it can never close a posting. The full logic is in
[`sql/spark_gaps_and_islands.sql`](sql/spark_gaps_and_islands.sql).

## Data sources and right to use

| Source | How it is obtained | Size / rate | Use |
|---|---|---|---|
| Greenhouse Job Board API | `boards-api.greenhouse.io/v1/boards/<slug>/jobs`, public JSON | 1,418 boards | Public, unauthenticated endpoint that employers' career pages call |
| Lever Postings API | `api.lever.co/v0/postings/<slug>?mode=json` | 429 boards | same |
| Ashby Job Board API | `api.ashbyhq.com/posting-api/job-board/<slug>` | 512 boards | same |
| Board list | GitHub `Feashliaa/job-board-aggregator`, MIT license | 15,862 seed slugs, probed once; 2,359 kept (≥ 20 jobs) | Slugs only (`config/registry/SOURCE.md`) |
| State pay-transparency laws | Hand-checked table with source links | 6 jurisdictions (CO, CA, WA, NY, IL, ON) | `config/pay_laws.csv` |

The collector sends one request per board per snapshot, with a user agent that names the project and a contact
address, and backs off on errors.

Volume over the final window (121 snapshots, 2026-11-11 03:00 UTC to 2026-12-11 00:00 UTC): about 216k postings and
3.0 GB of raw JSON per snapshot, 12 GB per day, 364 GB raw (33 GB gzipped) in total. Details:
[`docs/evidence/volume.md`](docs/evidence/volume.md).

**The data is not in this repo.** It lives in a Cloud Storage bucket and in MongoDB Atlas. To get it, run the
collector (below). `sample_data/` holds six small hand-made snapshots in the same format, so the Spark jobs and tests
run without any cloud account.

## Ghost Index

| Signal | Meaning | Defined for |
|---|---|---|
| S1 Zombie | share of postings 90+ days old | every company |
| S2 Repost | share of confirmed closes that came back as a new posting | ≥ 5 confirmed closes |
| S3 Fake-fresh | share of postings whose date moved while the text stayed the same | Greenhouse, Ashby |
| S4 Pay hidden | share with no pay range where a law requires one | ≥ 10 covered postings |

Each signal is smoothed toward the overall rate, `(x + 10·p₀) / (n + 10)`, then turned into a percentile (S1 and S3
within each ATS, S2 and S4 across all). GI = 100 × the mean of the defined percentiles. Tiers: 0–33 Alive,
34–66 Haunted, 67–100 Ghost Town. A company needs ≥ 20 postings to be scored and ≥ 50 to be on a leaderboard.
In the code and SQL, S4 is still named `s5` (`s5_pct`), from an earlier numbering.

The index compares posting behavior with peers over 30 days. It does not prove intent.

## Results (final data)

- 323,077 postings tracked; 35.2% were 90+ days old when last seen (Lever 57%).
- Old postings rarely close: 6.7% of postings over a year old closed within 21 days, vs 35.7% of postings under
  30 days old.
- 2,306 employers scored: 391 Alive, 1,476 Haunted, 439 Ghost Town.
- 13.7% of confirmed closes came back as a new posting.
- 84% of postings show a pay range where a law requires one, vs 55% elsewhere.

The leaderboards are a reference only. Most of the top employers are small boards seen for 30 days, and some have only
S1 defined.

## Checks

| Check | Result |
|---|---|
| C1 ask it twice: zombie rate in DuckDB SQL and in MQL | PASS, 37.8354% both; top 5 identical |
| C2 job counts of 5 random boards vs the live API | PASS, 5 of 5 within 5% |
| C3 raw `n_jobs` vs silver rows, every snapshot × ATS | PASS, 26,325,306 = 26,325,306 |
| C4 10 random CLOSED postings on the live board | PASS, 0 of 10 still listed |
| C7 Claude's MCP answers re-computed in MQL | PASS, 5 of 5 |

Details and the queries: [`docs/evidence/checks.md`](docs/evidence/checks.md).

## How to run

Requirements: Python 3.10+, Java 17 (for local Spark), and for the cloud part a Google Cloud project with the
`gcloud` CLI, a MongoDB Atlas cluster, Node.js 22+ and Claude Desktop. Commands below are for Windows PowerShell,
run from the repo root.

### 1. Setup

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
pip install -e .
Copy-Item .env.example .env      # then fill in GCP_PROJECT, BUCKET, CONTACT_EMAIL, MONGODB_URI
```

`.env` is in `.gitignore`. No key or connection string is stored anywhere else in the repo.

### 2. Try it locally on the sample data (no cloud)

```powershell
pytest                                                    # collector, streaming, gold, scoring tests
Copy-Item -Recurse sample_data sample_run
python -m ghostbusters.streaming.bronze_to_silver --root sample_run
python -m ghostbusters.streaming.check_silver --root sample_run
python -m ghostbusters.history.build_gold --root sample_run
```

The expected events for each sample posting are listed in [`sample_data/README.md`](sample_data/README.md).

### 3. Full pipeline on Google Cloud

```powershell
.\infra\01_setup.ps1                        # APIs, bucket, service account
python scripts/build_active_registry.py --upload   # probe the seed slugs, keep boards with >= 20 jobs
.\infra\02_deploy_collector.ps1             # build and deploy the Cloud Run job
.\infra\03_scheduler.ps1                    # run it every 6 h
python scripts/check_health.py              # snapshot health
.\infra\15_offline_run.ps1                  # one Dataproc workflow: stream -> check_silver -> build_gold
.\infra\16_offline_status.ps1               # progress, then the check and gold summaries
```

`15_offline_run.ps1` creates its own cluster and deletes it when the workflow ends. Step by step instead:
`10_cluster_up.ps1`, `11_submit.ps1` (stream + check), `14_build_gold.ps1`, `13_cluster_down.ps1`.

### 4. Analysis, scoring, serving

```powershell
gcloud storage cp -r gs://<bucket>/gold data/processed/
python scripts/make_eda_notebook.py notebooks/01_eda.ipynb   # then run the notebook: figures in docs/figs/
python -m ghostbusters.scoring.run_scoring                   # DuckDB: signals + Ghost Index
python -m ghostbusters.storage.load_mongo                    # Atlas collections, indexes, Atlas Search
python scripts/ask_twice.py                                  # C1
python scripts/check_against_source.py --c2-aligned          # C2 (C2 + C4 without the flag)
python scripts/setup_mcp_config.py                           # adds the read-only MongoDB MCP server to Claude Desktop
python scripts/mcp_checks.py                                 # C7: MQL answers to the demo questions
```

Atlas Search index definitions: [`infra/atlas_search_indexes.json`](infra/atlas_search_indexes.json).
MCP setup and the demo questions: [`docs/final/mcp_demo.md`](docs/final/mcp_demo.md).
After the demo: `python scripts/setup_mcp_config.py --remove`.

## Repository layout

```
src/ghostbusters/
  collector/      Cloud Run collector (greenhouse.py, lever.py, ashby.py, main.py)
  registry/       active board list
  streaming/      bronze_to_silver.py (Structured Streaming), check_silver.py, schemas.py
  history/        build_gold.py, gold_sql.py (Spark SQL star schema)
  scoring/        run_scoring.py (DuckDB)
  storage/        fs.py (local / GCS), load_mongo.py (Atlas)
sql/              spark_gaps_and_islands.sql, signals.sql, ghost_index.sql
config/           registry, pay laws, title rules, board exclusions, settings
infra/            PowerShell scripts for GCP and Dataproc, Atlas Search indexes
scripts/          health, checks (C1, C2, C4, C7), MCP setup, notebook builder
notebooks/        01_eda.ipynb
tests/            pytest suites and fixtures
sample_data/      six small snapshots for local runs
docs/             final slides, architecture diagram, evidence (checks, EDA tables), figures
```

## Limits

- The Ghost Index is a ranking of behavior over 30 days, not proof of intent.
- S1 relies on the employer's own posted date. Older postings close far less often, so the date carries information.
- Companies with fewer defined signals get more extreme scores. Lever has no S3.
- S2 is a lower bound: only 30 days of history.
- S4 cannot see the employer-size exemptions in pay laws.
- Three ATSs and boards with ≥ 20 jobs, so the sample leans toward tech.

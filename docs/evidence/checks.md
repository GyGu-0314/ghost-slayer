# Checks

Final data: freeze run of 2026-12-11, 121 snapshots `20261111T0300Z` … `20261211T0000Z`.

| ID | Check | Result | Evidence |
|---|---|---|---|
| C1 | Ask it twice: DuckDB SQL vs MQL | **PASS**: 6 / 6 identical | `ask_twice.csv` |
| C2 | Live API vs a snapshot, 5 random boards (±5%) | **PASS**: 5 / 5 within 5%, newest snapshot vs live API (≤ 6 h apart). First run, freeze snapshot vs live API ~19 h later: 4 / 5 | `c2_source_check_aligned.csv`, `c2_source_check.csv` |
| C3 | Row counts raw `n_jobs` vs `posting_obs`, every snapshot × ATS | **PASS**: 26,325,306 = 26,325,306 (diff 0 on all 363 rows) | check_silver output, `progress_log.md` 12/11 |
| — | Integrity | **PASS**: 0 duplicate posting keys, 0 duplicate fetch keys, 0 unparsed fetch rows; `fact_posting.post_key` unique | same |
| C4 | 10 random CLOSED postings: still on the live board? | **PASS**: 0 / 10 still listed (rule: ≤ 1) | `c4_closed_check.csv` |
| C5 | Pay regex hand check (60 postings) | **not done** (time) → pay results are described with that caveat | — |
| C6 | Is the self-reported age believable? | **yes**: older postings close far less often (below) | `c6_age_vs_close.csv`, `docs/figs/c6_age_vs_close.png` |
| C7 | Claude's MCP answers re-computed in MQL | **PASS**: 5 / 5 match (`scripts/mcp_checks.py`) | `docs/final/mcp_demo.md`, `mcp_checks.csv` |

## C1 Ask it twice

Q1 = zombie rate (`stale_90` share) over all postings of scored companies (= the `postings` collection);
Q2 = zombie rate of each of the top 5 companies on the shame leaderboard. DuckDB on the gold Parquet
(`scripts/ask_twice.py`, same SQL views as `run_scoring.py`) vs MQL aggregation on Atlas.

| Question | Company | DuckDB postings / stale | MQL postings / stale | Rate | Match |
|---|---|---|---|---|---|
| Q1 | all scored | 297,174 / 112,437 | 297,174 / 112,437 | 37.8354% | ✔ |
| Q2 #1 | lever:latitudeinc | 314 / 314 | 314 / 314 | 100.0% | ✔ |
| Q2 #2 | lever:wyetechllc | 270 / 259 | 270 / 259 | 95.93% | ✔ |
| Q2 #3 | lever:tsmg | 4,527 / 4,238 | 4,527 / 4,238 | 93.62% | ✔ |
| Q2 #4 | lever:omnidesigntech | 56 / 56 | 56 / 56 | 100.0% | ✔ |
| Q2 #5 | lever:csit | 108 / 102 | 108 / 102 | 94.44% | ✔ |

MQL:

```js
db.postings.aggregate([{ $group: { _id: null, postings: { $sum: 1 }, stale: { $sum: { $cond: ["$stale_90", 1, 0] } } } }])
db.postings.aggregate([{ $match: { company_key: { $in: [/* top 5 from companies.find({shame_rank: {$lte: 5}}) */] } } },
                       { $group: { _id: "$company_key", postings: { $sum: 1 }, stale: { $sum: { $cond: ["$stale_90", 1, 0] } } } }])
```

## C2 and C4 against the live APIs (`scripts/check_against_source.py`)

C2, same 5 random ACTIVE boards (seed 42) in both runs.

First run (2026-12-11 ~19 UTC): live job count vs the freeze snapshot `20261211T0000Z`, about 19 h apart:
shinvestmentsllc 77 → 76 (−1.3%), rox-data-corp 41 → 41, hillhousehome 39 → 39, rocketship 119 → 119,
prenuvo 29 → 27 (−6.9%). 4 / 5 within 5%.

Second run (`--c2-aligned`, 2026-12-11 20:15 UTC): live job count vs the newest complete snapshot `20261211T1800Z`
(the collector keeps running after the freeze), at most 6 h apart:
shinvestmentsllc 76 → 76, rox-data-corp 41 → 41, hillhousehome 39 → 39, rocketship 120 → 118 (−1.7%),
prenuvo 27 → 27. **5 / 5 within 5%.** The prenuvo gap in the first run came from postings that changed between
the freeze and the live call; the collector's count matches the API when both are taken close together.

C4: 10 random CLOSED postings (seed 42; not on GONE / EMPTIED / excluded boards), closes detected between 11/14 and
12/10, across 10 boards on all three ATSs: **none of the 10 post_ids is on its live board** (all boards HTTP 200).

## C6 Self-reported age vs closing

Postings already listed at the first snapshot (`present_at_start`, age from `posted_at`), share confirmed CLOSED
within 21 days of the first snapshot, by their age at that moment:

| Age at first snapshot | Postings | Closed within 21 days |
|---|---|---|
| < 30 days | 71,420 | 35.7% |
| 30–89 days | 57,127 | 28.1% |
| 90–179 days | 31,159 | 20.4% |
| 180–364 days | 24,701 | 13.0% |
| 365+ days | 33,684 | 6.7% |

A posting dated a year ago is about 5× less likely to close in three weeks than a fresh one, so the employer's own
date carries real information about whether the role is still being filled: S1 (zombie share) is kept as the
required core of the Ghost Index.

## Scoring checks

- `tests/test_scoring.py` (6 tests): exclusions, smoothing with the population rate, denominators, within-ATS
  percentiles, GI / tier, Wilson interval, G3 gate.
- G3 gate (`signal_coverage.csv`): S1 2,306 defined / 2,271 non-zero; S2 2,008 / 893; S3 1,888 / 292;
  S5 1,121 / 743 → all four enter GI.
- Sensitivity (`sensitivity.md`): dropping one signal, Spearman vs the full GI for N ≥ 50 is 0.77 (S2), 0.90 (S3),
  0.90 (S5).

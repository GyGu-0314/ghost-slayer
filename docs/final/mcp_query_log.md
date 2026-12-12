# ghostslayer: MCP query log (Claude Desktop, 2026-12-11)

Claude's own record of the 5 demo questions, exported from the Claude Desktop chat. Each answer was checked against
`scripts/mcp_checks.py` (C7: 5 / 5 match, see `mcp_demo.md`). All queries ran against connection `preconfigured`
(read-only MongoDB MCP server), database `ghostslayer`.

---

## 1. How many companies are in each Ghost Index tier?

All 2,306 companies have a tier.

| Tier | Companies | Share | GI range | Avg GI |
|---|---|---|---|---|
| Ghost Town | 439 | 19.0% | 66.5–99.8 | 76.9 |
| Haunted | 1,476 | 64.0% | 33.5–66.4 | 49.9 |
| Alive | 391 | 17.0% | 0.8–33.5 | 24.7 |

Claude noted that GI 33.5 appears in both Haunted and Alive (rounding at the tier boundary).

Tool `aggregate`, collection `companies`:

```json
[
  {"$group": {"_id": "$tier", "avg_gi": {"$avg": "$gi"}, "count": {"$sum": 1}, "max_gi": {"$max": "$gi"}, "min_gi": {"$min": "$gi"}}},
  {"$sort": {"avg_gi": -1}}
]
```

## 2. Ghost Town companies with more than 50 postings: top 5 by GI, evidence for the top one

108 Ghost Town companies have `n_postings` > 50. Top 5:

| # | Company (ATS) | GI | Postings | Open | Stale | Zombie rate | Signals |
|---|---|---|---|---|---|---|---|
| 1 | latitudeinc (Lever) | 99.8 | 314 | 314 | 314 | 100% | 1 |
| 2 | wyetechllc (Lever) | 99.3 | 270 | 270 | 259 | 95.9% | 1 |
| 3 | tsmg (Lever) | 99.1 | 4,527 | 4,527 | 4,238 | 93.6% | 2 (pay hidden 91.6%) |
| 4 | omnidesigntech (Lever) | 98.1 | 56 | 56 | 56 | 100% | 1 |
| 5 | csit (Lever) | 97.6 | 108 | 104 | 102 | 94.4% | 1 |

Evidence for latitudeinc: zombie rate 95% CI 98.8–100%, S1 percentile 0.9976, 0 confirmed closes, `only_s1: true`;
15 `oldest_open` evidence postings posted 2024-03-25 … 2024-05-30, aged 924–990 days (e.g. Mechanical Engineer,
Newport RI, 990 days; Financial Analyst, Delta OH, 979 days; Quality Control Technician, Hunt Valley MD, 924 days).
Claude's caveat: ages come from the board's own posted date (every item first seen 2026-11-11); the mix of roles
suggests a staffing agency with evergreen requisitions.

Tools `aggregate` (`$match` tier + n_postings > 50, `$facet` top-5 / total) and `find` (`_id: "lever:latitudeinc"`,
projection of evidence, percentiles, Wilson bounds).

## 3. Atlas Search: Stripe

One match, `greenhouse:stripe` (search score 13.27): GI 37.3, tier Haunted, zombie rate 30.5% (317 / 1,041),
95% CI 27.7–33.3%, 725 open postings, 4 signals, board ACTIVE.

Tools `collection-indexes` (found search index `company_name`) and `aggregate`:

```json
[
  {"$search": {"index": "company_name", "compound": {"should": [
    {"text": {"path": "name", "query": "stripe"}},
    {"autocomplete": {"path": "name", "query": "stripe"}}]}}},
  {"$limit": 10},
  {"$project": {"gi": 1, "tier": 1, "zombie_rate": 1, "n_postings": 1, "stale_postings": 1, "score": {"$meta": "searchScore"}}}
]
```

## 4. Open California postings where a pay range is required: how many show none?

**3,982 of 27,865 = 14.3%**; 23,883 show a range. For comparison, closed CA pay-required postings: 1,107 of 9,138
(12.1%) without a range. Claude's caveat: `pay_present` is a detection flag and may miss unusual formats.

Tool `aggregate`, collection `postings`:

```json
[
  {"$match": {"state_code": "CA"}},
  {"$group": {"_id": {"pay_present": "$pay_present", "pay_required": "$pay_required", "status": "$status"}, "n": {"$sum": 1}}},
  {"$sort": {"_id.pay_present": 1, "_id.pay_required": 1, "_id.status": 1}}
]
```

## 5. Zombie rate (share of postings 90+ days old) per ATS

| ATS | Postings | Stale (90+ days) | Zombie rate | Open-only rate |
|---|---|---|---|---|
| Lever | 54,956 | 31,342 | 57.0% | 63.6% (27,806 / 43,740) |
| Greenhouse | 200,784 | 68,716 | 34.2% | 39.9% (53,262 / 133,462) |
| Ashby | 41,434 | 12,379 | 29.9% | 34.2% (10,349 / 30,292) |
| All | 297,174 | 112,437 | 37.8% | — |

Claude noted `stale_90` and `age_days >= 90` disagree on 7 postings (rounding of `age_days`).

Tool `aggregate`, collection `postings`: `$group` by `$ats` with counts of `stale_90`, `age_days >= 90`, open and
open-stale postings, then `$addFields` zombie_rate.

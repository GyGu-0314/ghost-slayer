# Claude + MongoDB MCP (check C7)

Claude Desktop talks to the `ghostslayer` database on MongoDB Atlas through the official MongoDB MCP server, in
**read-only** mode. Every answer Claude gives is re-computed independently with MQL (`scripts/mcp_checks.py`,
output in `docs/evidence/mcp_checks.csv`).

## 1. Setup (no secrets in this file)

Requirements: Claude Desktop, Node.js ≥ 22 (tested with v26.13.0), the Atlas cluster loaded by
`python -m ghostbusters.storage.load_mongo`.

`python scripts/setup_mcp_config.py` adds this entry to Claude Desktop's `claude_desktop_config.json`
(Windows: `%APPDATA%\Claude\`; macOS: `~/Library/Application Support/Claude/`), reading the connection string
from the repo's `.env` so it is never typed or shown:

```json
{
  "mcpServers": {
    "ghostslayer-mongodb": {
      "command": "npx",
      "args": ["-y", "mongodb-mcp-server@latest", "--readOnly"],
      "env": { "MDB_MCP_CONNECTION_STRING": "<MONGODB_URI from .env — never commit it>" }
    }
  }
}
```

- `--readOnly`: the server exposes only read, connect and metadata tools (no insert / update / delete / drop).
- The connection string is passed as an environment variable, not a command-line argument (it would show in
  process lists). The config file lives outside the repo.
- Restart Claude Desktop completely after the change; the tools appear under the "ghostslayer-mongodb" connector.
- To remove it after the demo: `python scripts/setup_mcp_config.py --remove`.

Collections Claude sees: `companies` (2,306 scored companies, one document each with signals, GI, tier and an embedded
`evidence` array) and `postings` (297,174 postings of those companies, no text). Atlas Search indexes:
`companies.company_name`, `postings.posting_title`.

## 2. Questions, Claude's answers, MQL check

Ask in a new Claude Desktop chat, in this order. Start the chat with: *"Use the ghostslayer-mongodb MCP server,
database ghostslayer."*

| # | Question to Claude | MQL check (`mcp_checks.py`) | Claude's answer | Match |
|---|---|---|---|---|
| 1 | How many companies are in each Ghost Index tier in the companies collection? | Alive 391 · Haunted 1,476 · Ghost Town 439 | Alive 391 · Haunted 1,476 · Ghost Town 439 (+ GI range and mean per tier) | ✔ |
| 2 | Which Ghost Town companies have more than 50 postings? List the top 5 by Ghost Index, and show the evidence for the top one. | latitudeinc 99.8 · wyetechllc 99.3 · tsmg 99.1 · omnidesigntech 98.1 · csit 97.6; top one: 314 postings, zombie rate 100%, 15 evidence postings, oldest 990 days | 108 Ghost Town companies with > 50 postings; top 5 latitudeinc 99.8 · wyetechllc 99.3 · tsmg 99.1 · omnidesigntech 98.1 · csit 97.6; evidence for latitudeinc: 15 oldest open postings, 924–990 days, 0 confirmed closes, only S1 | ✔ |
| 3 | Use Atlas Search on the companies collection to find Stripe. What are its Ghost Index, tier and zombie rate? | greenhouse:stripe · GI 37.3 · Haunted · zombie rate 30.5% · 1,041 postings | Atlas Search (compound text + autocomplete on `name`) → greenhouse:stripe · GI 37.3 · Haunted · zombie rate 30.5% (317 / 1,041) | ✔ |
| 4 | Among open postings in California where a pay range is legally required, how many show no pay range, and what share is that? | 3,982 of 27,865 = 14.3% | 3,982 of 27,865 = 14.3% | ✔ |
| 5 | What is the zombie rate (share of postings 90+ days old) for each ATS in the postings collection? | ashby 29.9% (12,379 / 41,434) · greenhouse 34.2% (68,716 / 200,784) · lever 57.0% (31,342 / 54,956) | ashby 29.9% · greenhouse 34.2% · lever 57.0% (same counts) | ✔ |

The MQL pipelines are printed by `python scripts/mcp_checks.py` and saved with their results in
`docs/evidence/mcp_checks.csv`. The same numbers also come out of DuckDB on the gold Parquet (see `checks.md`, C1).

**Result (C7): 5 of 5 answers match the MQL check exactly.** Claude ran the questions on 2026-12-11 in Claude
Desktop through `ghostslayer-mongodb` (connection `preconfigured`, tools `aggregate`, `find`, `collection-indexes`).
Its own pipelines differ from ours (e.g. `$facet`, `compound` search, grouping by status/pay flags) but give the same
numbers. Extra cross-checks: Q2 "108 with > 50 postings" vs 114 with ≥ 50 in `scoring_summary.csv` (6 companies have
exactly 50); Claude's notes were also correct and are explained here:
- "GI 33.5 in both Haunted and Alive": `gi` is stored rounded to 1 decimal, the tier is cut on the unrounded value
  (e.g. 33.46 → Alive, 33.52 → Haunted, both shown as 33.5). Not an error.
- "`stale_90` vs `age_days >= 90` differ on 7 postings": `age_days` is rounded to 2 decimals (89.996 → 90.00);
  `stale_90` uses exact seconds.

Full query log as Claude reported it: `docs/final/mcp_query_log.md`. Screenshot for the slides: `docs/final/mcp_screens/`.

## 3. Wording guardrail

The Ghost Index is a relative ranking of observable posting behavior over 30 days. Answers say "the Ghost Index is X,
based on …", never that an employer posts fake jobs.

## 4. Live demo in the recording (question 2, ~1.5 min)

1. Claude Desktop, new chat (connector `ghostslayer-mongodb` on). Type:
   > Use the ghostslayer-mongodb MCP server, database ghostslayer. Which Ghost Town companies have more than 50 postings? List the top 5 by Ghost Index with their zombie rate, and show the 3 oldest evidence postings for the top one.
   Say: *"I ask Claude in plain English. It calls the MongoDB MCP server, read-only, and writes the aggregation itself."*
   Click the "Aggregate" / "Find" tool line to show the pipeline Claude ran.
2. Point at the answer: latitudeinc 99.8, wyetechllc 99.3, tsmg 99.1, omnidesigntech 98.1, csit 97.6; latitudeinc
   postings first posted in spring 2024, ~990 days old. Say: *"This is a reference ranking of posting behavior, not proof of intent."*
3. Switch to PowerShell (`ghost` first, screen cleared with `cls`), run `python scripts/mcp_checks.py --q 2`.
   Say: *"Ask it twice: the same question as my own MQL pipeline gives the same five companies and the same numbers."*

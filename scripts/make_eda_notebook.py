"""Build notebooks/01_eda.ipynb (WP5, checkpoint part). Run from the repo root."""
import sys
import nbformat as nbf

nb = nbf.v4.new_notebook()
C = []
md = lambda s: C.append(nbf.v4.new_markdown_cell(s))  # noqa: E731
code = lambda s: C.append(nbf.v4.new_code_cell(s))  # noqa: E731

md("""# Ghost Slayer · 01 EDA (final data)

DuckDB over the gold star schema (Parquet) built by `build_gold` on Dataproc.
Input: `data/processed/gold/` (download: `gcloud storage cp -r gs://<bucket>/gold data/processed/`).
Data window: freeze run of 2026-12-11, **121 snapshots** `20261111T0300Z` … `20261211T0000Z` (30 days),
2,359 tracked boards.

Figures → `docs/figs/`, the numbers behind them → `docs/evidence/eda_*.csv`. Plan 6.6 figures 1–8, plus C6.

**Board exclusions.** Boards with `dim_company.board_status` `GONE` (last fetch 404) or `EMPTIED` (latest successful
count < 20% of the board's peak, peak ≥ 10; user decision 2026-11-16) are left out of the lifecycle numbers below,
as in every signal.""")

code("""import os
from pathlib import Path
import duckdb
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
GOLD = ROOT / "data/processed/gold"
FIGS = ROOT / "docs/figs"; FIGS.mkdir(parents=True, exist_ok=True)
EVID = ROOT / "docs/evidence"

con = duckdb.connect()
for t in ["fact_posting", "fact_event", "fact_snapshot", "dim_company", "dim_role", "dim_jurisdiction", "dim_date"]:
    con.execute(f"CREATE OR REPLACE VIEW {t} AS SELECT * FROM read_parquet('{(GOLD / t).as_posix()}/*.parquet')")

# boards left out of lifecycle numbers: GONE (404) + EMPTIED (fell to < 20% of peak), both set by build_gold
con.execute('''
CREATE OR REPLACE VIEW excluded_boards AS
SELECT company_key, board_status AS reason, max_n_jobs, last_n_jobs, n_postings
FROM dim_company WHERE board_status IN ('GONE', 'EMPTIED')''')
con.execute('''CREATE OR REPLACE VIEW fp AS SELECT * FROM fact_posting
               WHERE company_key NOT IN (SELECT company_key FROM excluded_boards)''')
con.execute('''CREATE OR REPLACE VIEW fe AS SELECT * FROM fact_event
               WHERE company_key NOT IN (SELECT company_key FROM excluded_boards)''')
q = lambda s: con.execute(s).df()

# one style for every figure (matches the final deck: ink 111111, paper ECE9E1, red E2231A)
BG, FG, MUTED, RED, DRED, GRAY = "#ECE9E1", "#111111", "#555555", "#E2231A", "#B81C15", "#8A8A8A"
LIME, LIME2 = RED, DRED   # accent names kept from the checkpoint version
ATS_COLOR = {"greenhouse": FG, "lever": RED, "ashby": GRAY}
plt.rcParams.update({
    "figure.facecolor": BG, "axes.facecolor": BG, "savefig.facecolor": BG, "axes.edgecolor": MUTED,
    "axes.labelcolor": FG, "text.color": FG, "xtick.color": MUTED, "ytick.color": MUTED, "grid.color": "#D6D2C8",
    "axes.grid": True, "grid.linewidth": 0.6, "font.family": "DejaVu Sans", "font.size": 12,
    "axes.titlesize": 15, "axes.titleweight": "bold", "axes.spines.top": False, "axes.spines.right": False,
    "legend.frameon": False, "figure.dpi": 110, "axes.axisbelow": True,
})
thousands = FuncFormatter(lambda x, _: f"{x:,.0f}")
def save(fig, name):
    fig.savefig(FIGS / f"{name}.png", dpi=200, bbox_inches="tight")
    plt.close(fig)
    print("saved", FIGS / f"{name}.png")
q("SELECT * FROM excluded_boards ORDER BY reason, company_key")""")

md("## 0. Overview")
code("""ov = q('''
SELECT (SELECT COUNT(DISTINCT snapshot_id) FROM fact_snapshot) AS snapshots,
       (SELECT MIN(snapshot_ts) FROM fact_snapshot) AS first_snapshot,
       (SELECT MAX(snapshot_ts) FROM fact_snapshot) AS last_snapshot,
       (SELECT COUNT(*) FROM dim_company) AS boards,
       (SELECT COUNT(*) FROM excluded_boards) AS boards_excluded,
       (SELECT COUNT(*) FROM fact_posting) AS postings_all,
       (SELECT COUNT(*) FROM fp) AS postings,
       (SELECT COUNT(*) FROM fp WHERE status = 'OPEN') AS open,
       (SELECT COUNT(*) FROM fp WHERE status = 'CLOSED') AS closed,
       (SELECT COUNT(*) FROM fp WHERE status = 'CLOSED_UNCONFIRMED') AS closed_unconfirmed,
       (SELECT COUNT(*) FROM fp WHERE NOT present_at_start) AS opened_during_window,
       (SELECT ROUND(100.0 * AVG(CASE WHEN stale_90 THEN 1 ELSE 0 END), 1) FROM fp) AS pct_stale_90,
       (SELECT ROUND(100.0 * AVG(CASE WHEN stale_90 THEN 1 ELSE 0 END), 1) FROM fp WHERE status = 'OPEN') AS pct_stale_90_open,
       (SELECT COUNT(*) FROM fp WHERE reposted) AS closed_then_reposted,
       (SELECT COUNT(*) FROM fp WHERE n_date_resets > 0) AS postings_with_date_reset
''')
ov.to_csv(EVID / "eda_overview.csv", index=False)
ov.T""")

md("## Figure 1 · Scale per snapshot (tracked boards)")
code("""snap = q('''SELECT snapshot_ts, ats, n_boards_ok, n_boards_fail, n_postings, bytes
           FROM fact_snapshot ORDER BY snapshot_ts, ats''')
snap.to_csv(EVID / "eda_fig1_scale.csv", index=False)
tot = snap.groupby("snapshot_ts", as_index=False)[["n_boards_ok", "n_boards_fail", "n_postings", "bytes"]].sum()
fig, ax = plt.subplots(figsize=(13, 4.6))
ys = [snap[snap.ats == a].set_index("snapshot_ts").reindex(tot.snapshot_ts)["n_postings"].fillna(0).values
      for a in ["greenhouse", "lever", "ashby"]]
ax.stackplot(tot.snapshot_ts, ys, colors=[ATS_COLOR[a] for a in ["greenhouse", "lever", "ashby"]],
             labels=["greenhouse", "lever", "ashby"], alpha=0.9)
ax.yaxis.set_major_formatter(thousands); ax.set_ylabel("postings")
ax2 = ax.twinx(); ax2.plot(tot.snapshot_ts, tot.bytes / 1e9, color=RED, linewidth=1.4, linestyle=":")
ax2.set_ylabel("raw API GB (dotted)", color=RED); ax2.set_ylim(0, (tot.bytes / 1e9).max() * 1.3); ax2.grid(False)
ax2.spines["right"].set_visible(True)
ax.set_title(f"Postings per snapshot, {len(tot)} snapshots (dotted: raw GB)", pad=34)
ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=3)
fig.autofmt_xdate()
save(fig, "fig1_scale")
tot[["n_postings", "bytes"]].describe().loc[["mean", "min", "max"]]""")
md("**Finding.** Volume is steady at ~216k postings / ~3.0 GB raw per tracked snapshot (range 195k–222k) over 121 "
   "snapshots, drifting down slowly in December; the very first snapshot is lower because 8 large boards exceeded "
   "the original 30 MB cap (fixed by raising it to 100 MB).")

md("## Figure 2 · How old are listed postings? (self-reported `posted_at`, log axis)")
code("""age = q('''SELECT ats, age_days, status FROM fp WHERE age_source = 'posted_at' ''')
open_age = age[age.status == "OPEN"]
import numpy as np
fig, ax = plt.subplots(figsize=(12, 4.6))
for ats in ["greenhouse", "lever", "ashby"]:
    a = np.sort(open_age[open_age.ats == ats].age_days.clip(lower=0.1).values)
    surv = 1.0 - np.arange(1, len(a) + 1) / len(a)          # share of open postings older than x
    ax.plot(a, surv, color=ATS_COLOR[ats], linewidth=2.4,
            label=f"{ats}: median {np.median(a):.0f} d, {(a >= 90).mean():.0%} older than 90 d")
ax.axvline(90, color=LIME2, linestyle="--", linewidth=1.5)
ax.text(95, 0.93, "90 days (S1 zombie line)", color=LIME2)
ax.set_xscale("log"); ax.set_xlim(0.5, None); ax.set_ylim(0, 1)
ax.yaxis.set_major_formatter(FuncFormatter(lambda y, _: f"{y:.0%}"))
ax.set_xlabel("age at last sighting (days since posted_at, log scale)"); ax.set_ylabel("share of open postings older than x")
ax.set_title("How old are open postings?"); ax.legend(loc="lower left")
save(fig, "fig2_age_by_ats")
by_ats = q('''SELECT ats, COUNT(*) AS open_postings,
                 ROUND(MEDIAN(age_days), 1) AS median_age_days,
                 ROUND(QUANTILE_CONT(age_days, 0.9), 1) AS p90_age_days,
                 ROUND(100.0 * AVG(CASE WHEN stale_90 THEN 1 ELSE 0 END), 1) AS pct_stale_90,
                 ROUND(100.0 * AVG(CASE WHEN age_days >= 365 THEN 1 ELSE 0 END), 1) AS pct_over_1y,
                 ROUND(100.0 * AVG(CASE WHEN age_source = 'first_seen' THEN 1 ELSE 0 END), 2) AS pct_no_posted_at
              FROM fp WHERE status = 'OPEN' GROUP BY ats ORDER BY ats''')
by_ats.to_csv(EVID / "eda_fig2_age_by_ats.csv", index=False)
by_ats""")
md("**Finding.** Ages differ sharply by ATS: median open age Ashby 55 d, Greenhouse 62 d, Lever 140 d; 59% of open "
   "Lever postings are 90+ days old vs 40% (Greenhouse) and 34% (Ashby). The date fields mean different things "
   "(Greenhouse `first_published`, Lever `createdAt`, Ashby `publishedAt`), so S1 percentiles are ranked within each ATS (plan 6.4).")

md("## Figure 3 · Postings per board: a long tail (first full snapshot, all 9,312 parsed boards)")
code("""bs = pd.read_csv(EVID / "board_sizes_20261111T0300Z.csv")
bs = bs[(bs.http_status == 200) & bs.n_jobs.notna()]
sizes = np.sort(bs.n_jobs.values)[::-1]
fig, ax = plt.subplots(figsize=(12, 4.6))
ax.plot(np.arange(1, len(sizes) + 1), np.maximum(sizes, 0.8), color=LIME, linewidth=2.2)
ax.axhline(20, color=MUTED, linestyle="--", linewidth=1.2)
share_lt20 = (sizes < 20).mean()
ax.text(1.2, 13, f"20 postings: {share_lt20:.1%} of boards are below", color=MUTED)
ax.set_xscale("log"); ax.set_yscale("log")
ax.set_xlabel("board rank (log)"); ax.set_ylabel("postings on the board (log)")
ax.set_title("Postings per board, ranked")
save(fig, "fig3_board_long_tail")
top = bs.sort_values("n_jobs", ascending=False)
lt = pd.DataFrame({"parsed_boards": [len(bs)], "pct_lt_20": [round(100 * share_lt20, 1)],
                   "median_postings": [float(np.median(sizes))],
                   "pct_postings_in_top_1pct_boards": [round(100 * top.n_jobs.head(max(1, len(top) // 100)).sum() / top.n_jobs.sum(), 1)],
                   "zero_postings": [int((sizes == 0).sum())]})
lt.to_csv(EVID / "eda_fig3_long_tail.csv", index=False)
lt""")
md("**Finding → decision.** Three quarters of boards have fewer than 20 postings, too few for any rate → "
   "track and score only boards with ≥ 20 postings (2,359 boards, 83% of postings).")

md("## Figure 4 · Missing / unusable fields by ATS (posting level)")
code("""miss = q('''
SELECT ats,
  100.0 * AVG(CASE WHEN age_source = 'first_seen' THEN 1 ELSE 0 END) AS posted_at,
  100.0 * AVG(CASE WHEN location_raw IS NULL THEN 1 ELSE 0 END) AS location_raw,
  100.0 * AVG(CASE WHEN country IS NULL THEN 1 ELSE 0 END) AS country,
  100.0 * AVG(CASE WHEN region IS NULL THEN 1 ELSE 0 END) AS region,
  100.0 * AVG(CASE WHEN job_id IS NULL THEN 1 ELSE 0 END) AS job_id,
  100.0 * AVG(CASE WHEN state_code IS NULL THEN 1 ELSE 0 END) AS state_code_derived,
  100.0 * AVG(CASE WHEN NOT pay_struct_any THEN 1 ELSE 0 END) AS pay_structured_field,
  100.0 * AVG(CASE WHEN NOT pay_present THEN 1 ELSE 0 END) AS pay_any_source
FROM fp GROUP BY ats ORDER BY ats''').set_index("ats")
miss.round(2).to_csv(EVID / "eda_fig4_missing.csv")
from matplotlib.colors import LinearSegmentedColormap
cmap = LinearSegmentedColormap.from_list("g", ["#FAF9F5", RED])
fig, ax = plt.subplots(figsize=(13, 3.4))
im = ax.imshow(miss.values, cmap=cmap, vmin=0, vmax=100, aspect="auto")
ax.set_xticks(range(len(miss.columns)), [c.replace("_", " ") for c in miss.columns], rotation=20, ha="right")
ax.set_yticks(range(len(miss.index)), miss.index); ax.grid(False)
for i in range(miss.shape[0]):
    for j in range(miss.shape[1]):
        v = miss.values[i, j]
        ax.text(j, i, f"{v:.0f}%", ha="center", va="center", color="#FFFFFF" if v > 55 else FG, fontsize=11)
ax.set_title("Share of postings missing each field (%)")
save(fig, "fig4_missing_by_ats")
miss.round(1)""")
md("**Finding → decision.** Only Ashby has a structured state (`region`); Greenhouse has neither country nor "
   "region → `state_code` is derived from free-text `location_raw` (regex + names + city list), and is null when "
   "a posting lists several states or only 'Remote'. `job_id` exists only on Greenhouse → repost rule ① is "
   "Greenhouse-only, rule ② (title + location + text) covers all three.")

md("## Figure 7 · OPENED and CLOSED events per snapshot")
code("""ev = q('''SELECT event_ts, event_type, COUNT(*) AS n FROM fe
           WHERE event_type IN ('OPENED', 'CLOSED') GROUP BY 1, 2 ORDER BY 1''')
pv = ev.pivot(index="event_ts", columns="event_type", values="n").fillna(0).astype(int)
pv.to_csv(EVID / "eda_fig7_events_per_snapshot.csv")
fig, ax = plt.subplots(figsize=(13, 4.6))
ax.bar(pv.index, pv.get("OPENED", 0), width=0.1, color=GRAY, label="OPENED (new posting appears)")
ax.bar(pv.index + pd.Timedelta(hours=2), pv.get("CLOSED", 0), width=0.1, color=RED, label="CLOSED (gone for 2+ snapshots)")
ax.yaxis.set_major_formatter(thousands); ax.set_xlabel("snapshot (UTC) in which the change was first seen")
ax.set_title("Postings open and close in US working hours, quiet on weekends", pad=34)
ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=2)
fig.autofmt_xdate()
save(fig, "fig7_events_per_snapshot")
hour = q('''SELECT HOUR(event_ts) AS utc_hour, event_type, COUNT(*) AS n FROM fe
            WHERE event_type IN ('OPENED','CLOSED') GROUP BY 1, 2 ORDER BY 1, 2''')
hour.to_csv(EVID / "eda_fig7_events_by_hour.csv", index=False)
hour.pivot(index="utc_hour", columns="event_type", values="n")""")
md("**Finding → decision.** Closes cluster in the 00:00 and 18:00 UTC snapshots (US working hours: 88k of 112k "
   "closes) and are rare at 06:00/12:00 and on weekends. A 6-hour cadence resolves this rhythm; a posting that misses one "
   "snapshot is not closed (one-gap flicker merged), and CLOSED needs two absent successful snapshots, so the last "
   "snapshot's disappearances stay CLOSED_UNCONFIRMED (2,055 on kept boards).")

md("## Concentration, families, examples, signal previews")
code("""top_close = q('''SELECT company_key, COUNT(*) AS closed FROM fe WHERE event_type = 'CLOSED'
                 GROUP BY 1 ORDER BY 2 DESC LIMIT 8''')
top_close["share_of_all_closes_pct"] = (100 * top_close.closed / q("SELECT COUNT(*) n FROM fe WHERE event_type='CLOSED'").n[0]).round(1)
top_close.to_csv(EVID / "eda_top_closing_boards.csv", index=False)
top_close""")
code("""fam = q('''SELECT r.job_family, COUNT(*) AS open_postings,
               ROUND(100.0 * AVG(CASE WHEN stale_90 THEN 1 ELSE 0 END), 1) AS pct_stale_90
           FROM fp JOIN dim_role r USING (role_key) WHERE status = 'OPEN'
           GROUP BY 1 ORDER BY 3 DESC''')
fam.to_csv(EVID / "eda_stale_by_family.csv", index=False)
fam""")
code("""# one concrete example each (only public posting data: title, board, dates, URL)
rep = q('''SELECT o.company_key, o.title, o.location_raw,
                  o.last_seen_ts AS old_last_seen, n.first_seen_ts AS new_first_seen,
                  o.url AS old_url, n.url AS new_url
           FROM fp n JOIN fp o ON o.post_key = n.repost_of
           WHERE o.company_key NOT LIKE 'lever:jobgether'
           ORDER BY (n.first_seen_ts - o.last_seen_ts) DESC, o.post_key LIMIT 5''')
dr = q('''SELECT e.company_key, p.title, e.event_ts, e.old_value AS posted_at_before, e.new_value AS posted_at_after, p.url
          FROM fe e JOIN fp p USING (post_key) WHERE e.event_type = 'DATE_RESET'
          ORDER BY e.event_ts, e.post_key LIMIT 5''')
rep.to_csv(EVID / "eda_examples_repost.csv", index=False)
dr.to_csv(EVID / "eda_examples_date_reset.csv", index=False)
display(rep); display(dr)""")
code("""q('''SELECT 'reposted share of confirmed closes (%)' AS metric,
            ROUND(100.0 * SUM(CASE WHEN reposted THEN 1 ELSE 0 END) / COUNT(*), 1) AS value
     FROM fp WHERE status = 'CLOSED'
     UNION ALL
     SELECT 'date-reset postings among Greenhouse/Ashby postings seen 8+ times (%)',
            ROUND(100.0 * AVG(CASE WHEN n_date_resets > 0 THEN 1 ELSE 0 END), 2)
     FROM fp WHERE ats IN ('greenhouse', 'ashby') AND n_obs >= 8
     UNION ALL
     SELECT 'pay range shown where a law requires it (%)',
            ROUND(100.0 * AVG(CASE WHEN pay_present THEN 1 ELSE 0 END), 1)
     FROM fp WHERE pay_required
     UNION ALL
     SELECT 'pay range shown where no law applies (%)',
            ROUND(100.0 * AVG(CASE WHEN pay_present THEN 1 ELSE 0 END), 1)
     FROM fp WHERE pay_required = false''').to_csv(EVID / "eda_signal_previews.csv", index=False)
pd.read_csv(EVID / "eda_signal_previews.csv")""")


md("## Figure 5 · Zombie share by job family × seniority (open postings)")
code("""hm = q(\'\'\'SELECT job_family, seniority, COUNT(*) AS open_postings,
                 ROUND(100.0 * AVG(CASE WHEN stale_90 THEN 1 ELSE 0 END), 1) AS pct_stale_90
          FROM fp WHERE status = 'OPEN' GROUP BY 1, 2\'\'\')
hm.to_csv(EVID / "eda_fig5_stale_family_seniority.csv", index=False)
fams = hm.groupby("job_family").open_postings.sum().sort_values(ascending=False).index.tolist()
sens = ["intern_newgrad", "ic", "senior", "staff_plus", "manager_plus"]
grid = hm.pivot(index="job_family", columns="seniority", values="pct_stale_90").reindex(index=fams, columns=sens)
cnt = hm.pivot(index="job_family", columns="seniority", values="open_postings").reindex(index=fams, columns=sens)
grid = grid.where(cnt >= 100)                      # hide cells with < 100 open postings
fig, ax = plt.subplots(figsize=(10, 5.6))
im = ax.imshow(grid.values, cmap=cmap, vmin=15, vmax=55, aspect="auto")
ax.set_xticks(range(len(sens)), [x.replace("_", " ") for x in sens]); ax.set_yticks(range(len(fams)), fams); ax.grid(False)
for i in range(grid.shape[0]):
    for j in range(grid.shape[1]):
        v = grid.values[i, j]
        if not np.isnan(v):
            ax.text(j, i, f"{v:.0f}", ha="center", va="center", color="#FFFFFF" if v > 45 else FG, fontsize=11)
ax.set_title("Open postings 90+ days old (%), cells with ≥ 100 postings")
save(fig, "fig5_stale_family_seniority")
grid.round(1)""")

md("## Figure 6 · Pay range shown, by state: where a law requires it vs not")
code("""pay = q(\'\'\'SELECT p.state_code, j.country, j.pay_law_effective_date IS NOT NULL AS law_state,
                  COUNT(*) AS postings,
                  COUNT(*) FILTER (WHERE pay_required) AS required,
                  ROUND(100.0 * AVG(CASE WHEN pay_present THEN 1 ELSE 0 END), 1) AS pct_pay_shown
           FROM fp p JOIN dim_jurisdiction j USING (state_code)
           GROUP BY 1, 2, 3 HAVING COUNT(*) >= 1000 ORDER BY pct_pay_shown DESC\'\'\')
pay.to_csv(EVID / "eda_fig6_pay_by_state.csv", index=False)
fig, ax = plt.subplots(figsize=(13, 4.6))
ax.bar(pay.state_code, pay.pct_pay_shown, color=[RED if l else GRAY for l in pay.law_state])
ax.set_ylim(0, 100); ax.set_ylabel("postings showing a pay range (%)"); ax.grid(axis="x", visible=False)
from matplotlib.patches import Patch
ax.legend(handles=[Patch(color=RED, label="pay-transparency law (CO CA WA NY IL ON)"), Patch(color=GRAY, label="no law in our table")],
          loc="upper right")
ax.set_title("Pay range shown, states/provinces with ≥ 1,000 postings")
save(fig, "fig6_pay_by_state")
pay""")

md("## Figure 8 · Outliers: very old postings, bulk closers")
code("""old = q(\'\'\'SELECT ats, COUNT(*) FILTER (WHERE age_days >= 730) AS open_over_2y,
                  COUNT(*) AS open_postings,
                  ROUND(100.0 * COUNT(*) FILTER (WHERE age_days >= 730) / COUNT(*), 1) AS pct_over_2y,
                  MAX(age_days) AS max_age_days
           FROM fp WHERE status = 'OPEN' GROUP BY 1 ORDER BY 1\'\'\')
old.to_csv(EVID / "eda_fig8_old_postings.csv", index=False)
bulk = q(\'\'\'WITH d AS (SELECT company_key, event_date, COUNT(*) AS n FROM fe WHERE event_type = 'CLOSED' GROUP BY 1, 2)
            SELECT d.company_key, d.event_date, d.n AS closes_that_day, c.n_postings,
                   ROUND(100.0 * d.n / c.n_postings, 1) AS pct_of_board
            FROM d JOIN dim_company c USING (company_key) WHERE d.n >= 100
            QUALIFY ROW_NUMBER() OVER (PARTITION BY d.company_key ORDER BY d.n DESC) = 1   -- worst day per board
            ORDER BY d.n DESC LIMIT 15\'\'\')
bulk.to_csv(EVID / "eda_fig8_bulk_closes.csv", index=False)
fig, ax = plt.subplots(figsize=(12, 4.6))
a = q("SELECT age_days FROM fp WHERE status = 'OPEN'").age_days.clip(upper=3650)
ax.hist(a / 365.0, bins=60, color=FG)
ax.axvline(2, color=RED, linestyle="--"); ax.text(2.05, ax.get_ylim()[1] * 0.85, "2 years", color=RED)
ax.set_yscale("log"); ax.set_xlabel("age of open posting (years, capped at 10)"); ax.set_ylabel("postings (log)")
ax.set_title("A long tail of postings listed for years")
save(fig, "fig8_outliers_age")
display(old); display(bulk)""")

md("## C6 · Is the self-reported age believable? Close rate within 21 days by age at the first snapshot")
code("""c6 = q(\'\'\'WITH s AS (SELECT MIN(snapshot_ts) AS t0 FROM fact_snapshot),
            b AS (SELECT p.*, (EPOCH(p.first_seen_ts) - EPOCH(p.first_posted_at)) / 86400.0 AS age0
                  FROM fp p WHERE present_at_start AND age_source = 'posted_at')
           SELECT CASE WHEN age0 < 30 THEN '1: < 30 d' WHEN age0 < 90 THEN '2: 30–89 d'
                       WHEN age0 < 180 THEN '3: 90–179 d' WHEN age0 < 365 THEN '4: 180–364 d' ELSE '5: 365+ d' END AS age_bucket,
                  COUNT(*) AS postings,
                  ROUND(100.0 * AVG(CASE WHEN status = 'CLOSED' AND closed_ts <= s.t0 + INTERVAL 21 DAY THEN 1 ELSE 0 END), 1)
                      AS pct_closed_within_21d
           FROM b CROSS JOIN s GROUP BY 1 ORDER BY 1\'\'\')
c6.to_csv(EVID / "c6_age_vs_close.csv", index=False)
fig, ax = plt.subplots(figsize=(9, 4.2))
ax.bar(c6.age_bucket.str[3:], c6.pct_closed_within_21d, color=[GRAY, GRAY, RED, RED, RED])
ax.set_ylabel("closed within 21 days (%)"); ax.grid(axis="x", visible=False)
ax.set_title("Postings already listed at the start: older ones close less")
save(fig, "c6_age_vs_close")
c6""")

md("""**Findings (figs 5, 6, 8, C6).** Zombie share is high in every family (32–48% of open postings), highest where
titles are unclassified ('other', 42% of open postings); pay ranges appear on 84% of postings where a law requires
them vs 55% elsewhere, but some no-law states (MA, DC, MD) are as high as law states; Lever has 22% of open postings
older than 2 years; one aggregator (`lever:jobgether`) produces 16% of all closes, 700–1,200 a day. **C6:** among
postings already listed at the first snapshot, 36% of those < 30 days old closed within 21 days vs 7% of those
365+ days old: the self-reported age carries real information, so S1 is a meaningful signal.

## Finding → design decision (final)

| EDA finding | Design decision |
|---|---|
| Greenhouse `updated_at` is refreshed in bulk (all Stripe postings share one value) | Ignore it; detect changes with our own `content_sha1` of the cleaned text |
| Lever has no update-time field | S3 (date freshening) only for Greenhouse and Ashby |
| 74.8% of boards have < 20 postings (Fig. 3) | Track and score only boards with ≥ 20 postings (2,359 boards, 83% of postings) |
| Fetches fail now and then; 23 boards went 404 mid-window | Compare only successful snapshots; closing needs 2 absences; 404 boards = `GONE`, no closes |
| 29 boards dropped to ~0 and stayed there (e.g. `lever:shieldai` 678 → 0, likely an ATS move) | Mark `EMPTIED` in build_gold; left out of every signal |
| Changes cluster in US working hours; weekends are quiet (Fig. 7) | Keep the 6-hour cadence; never close on one missed snapshot (flicker merge) |
| Only Ashby has a structured region; Greenhouse has no country (Fig. 4) | Derive `state_code` from free-text location; null when ambiguous or multi-state |
| Date fields mean different things per ATS (Fig. 2) | Rank S1 and S3 within each ATS |
| One aggregator board = 16% of all closes (Fig. 8) | Exclude `lever:jobgether` from scoring (`config/board_exclusions.csv`) |
| Older postings close far less often (C6) | Keep S1 (self-reported age) as the required core signal of GI |
""")

nb["cells"] = C
nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
nbf.write(nb, sys.argv[1])
print("wrote", sys.argv[1])

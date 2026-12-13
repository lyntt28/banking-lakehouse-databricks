# Run history and operating cost

Moved from the README. How the daily job ran on Databricks Free Edition (serverless), and what it costs in compute time.

## Run on Databricks (Free Edition, serverless)

`bank_dev` holds **53 business dates, 2025-01-31 → 2026-12-01**: 22 month-end snapshots
(2025-01-31 → 2026-10-31) then 31 consecutive daily dates (2026-11-01 → 2026-12-01). Every date
passed the DQ gate, the reconciliation gate and the atomic Gold publish — `ops.pipeline_runs`
holds 53 `SUCCESS` rows for Silver and 53 for Gold with no `FAILED` row, and
`ops.published_batches` holds exactly one activated batch per date. The worst single DQ rule
failure rate across the 53 dates was 3.06 % against a 5 % gate.

Rebuilt from scratch on 2026-12-05 at generator **`scale=0.3`**, then the last date was added by
the **real daily job**. Measured 2026-12-05 from `ops.pipeline_runs` / `ops.task_runs` and the job
run history:

![Daily job DAG on Databricks](images/databricks_job_dag.png)

| Step | Duration |
|---|---:|
| Regenerate landing, 52 dates | 11.8 min |
| Rebuild Bronze + Silver + Gold (`bronze` 182 s → `backfill_reset` 313.8 min → `dashboard_views` 35 s) | 317.4 min → **6.03 min / date** |
| Generate 2026-12-01, then **`banking_lakehouse_daily`** on that one new date | 11.9 min, then **15.4 min** |

**The daily job, one new business date: 15.4 min, all 8 tasks green.** This is the first time it
was measured on a genuinely new date:

| Task | Duration |
|---|---:|
| skip_gate / has_work | 16 s / 1 s |
| setup | 15 s |
| bronze (Auto Loader, only the new date's files) | 136 s |
| silver_gold (one date) | 446 s |
| dashboard_views | 23 s |
| governance (dry-run on Free Edition) | 13 s |
| table_docs (UC comments) | 269 s — first run after a rebuild, writes every comment |

`table_docs` is 37–39 s once nothing has changed, so a **steady-state daily run is ≈ 11.5 min**
(arithmetic, not a measurement). Per date in the backfill: Silver 170.8 s avg, Gold 179.6 s avg,
**355.0 s ≈ 5.9 min** end to end. The one new date cost 403 s of layer work inside its 446 s task
— a single date in the daily job is ~14 % dearer than the same date inside a 52-date backfill,
which amortises startup and runs with warm caches.

`silver_gold` is the bottleneck: per date, 15 Silver tables and 23 Gold tables, and the cost is
mostly fixed per Spark job / Delta commit, not data volume (a 2-row table takes seconds, see
ADR-020). The slowest steps are `gold:publish` 117.1 s and `silver:publish` 64.1 s; a single
Silver table check is 3.8–8.6 s. Step by step in [docs/benchmark_etl.md](benchmark_etl.md).

> **The code measured is not this repo's `main`.** Verified 2026-12-05 by exporting the deployed
> bundle (`/Workspace/Users/<user>/.bundle/banking-lakehouse/dev/files/`) and diffing it against
> `main`. It differs in **both** directions:
>
> | Deployed file | vs `main` |
> |---|---|
> | `lakehouse/pipelines/daily.py`, `pipelines/silver.py`, `control/serving.py` | **older** — the deploy came from branch `claude/zealous-carson-ji9ud1`, which forked before PR #52, so `find_corrections` still scans *every* Bronze date (identified in PR #74, `docs/verify_pr52.md`) |
> | `src/02_silver/00_daily_silver_gold.py` | **older** — no `timezone` / `correction_window_days` widget, so the job parameters of those names are passed but never read |
> | `src/00_setup/02_generate_sample_data.py`, `data_generator/generate.py`, `data_generator/core.py` | **newer** — the `scale` widget and the "calibrated" generator, committed on `claude/zealous-carson-ji9ud1` (no open PR) but not on `main`; the deployed `core.py` is 53 lines further on than that branch, so part of it exists only on the workspace |
> | `lakehouse/pipelines/gold.py`, `gold_steps.py`, `transforms/silver.py` | identical |
>
> So the `gold:*` times come from code identical to `main` and the `silver:*` times do not, and
> `scale=0.3` was only possible because of the uncommitted generator change. Re-deploying the
> bundle from this repo would align the pipeline with `main` but would overwrite that uncommitted
> generator work in the workspace.

**Still not measured:** `parallel=true` (every run on this build used `parallel=false`) and the
ADR-021 skip path. The `−27 % / −37 %` refactor comparison and the `~4.4 min / date` serving-view
figure come from the 2026-11-30 build (42 dates, `scale=1.0`), whose data no longer exists; they
are kept, labelled, in the benchmark doc and are not comparable to the numbers above.

## Operating cost

Measured on Databricks Free Edition (serverless), so no bill: costs below are in **compute
time**. Multiply by the DBU rate of serverless jobs for your cloud / region / tier to get money.

**Data size tested.** `bank_dev` runs at generator **`scale=0.3`**, not the default `scale=1.0`
the generator's `Sizes` dataclass describes, and with the "calibrated" generator. Counted on the
tables on 2026-12-05: **6 489 customers** (current SCD2 rows), **9 795 deposit accounts** and
**3 600 loan accounts** (current state), **~28.7k core transactions** and **~14.4k card
transactions per business date**, over **53 business dates**. Cumulative:
`silver.card_transactions_hist` 10 088 053 rows, `silver.core_transactions` 1 519 782 rows.

The deposit-account figure changed sharply with the "calibrated" generator — it was 69 119 on the
2026-12-04 build, because accounts accumulated without bound (the daily account file grew from
12 663 rows to 73 083 across the history, and `bronze.accounts` held 3 064 422 rows against
690 369 now). Per-date transaction volumes were unaffected.

Nothing larger than the `scale=1.0` build (~20k customers) has ever been run, so this repo makes
**no claim** about millions or billions of rows per day. At this size the time per date is
dominated by fixed cost per Spark job / Delta commit, not by volume (ADR-020) — cutting the
generator scale, and later cutting the account count by 85 %, barely moved the per-date time
(5.4 → 5.7 → 5.9 min across three builds, on three different code revisions). How it grows with
volume is not benchmarked.

| Workload | Frequency (prod) | Compute time per run |
|---|---|---|
| Daily job, 1 new date (skip_gate → has_work → setup → bronze → silver_gold → views → governance → docs) | 1 run that has work / day | **15.4 min measured** (2026-12-05, `parallel=false`, all 8 tasks green). Of that, `table_docs` 269 s was a first-run-after-rebuild; at its steady-state 37–39 s the run would be **≈ 11.5 min** (arithmetic, not measured) |
| `silver_gold`, 1 business date | — | **5.9 min measured** (avg of 53 dates in the backfill); **6.7 min** for the one date processed by the daily job |
| Daily job, no new business date | — | **3.1–3.2 min measured** (3 runs, 2026-12-05): bronze 62–69 s finds no new file, silver_gold 23–24 s finds nothing pending, every other task still runs |
| Daily job, `skip_gate` excludes the rest (ADR-021) | up to 4 / day | **Not measured.** The gate only computes an expected date when `expected_lag_days` is set, which it is not on dev, so `has_work` has always been `true` and the skip path has never been exercised on Databricks |
| `banking_monitor_daily` | 1 / day | reads `ops.*` only; not measured |
| `banking_maintenance_weekly` (OPTIMIZE / VACUUM) | 1 / week | not measured |
| `banking_ml_cross_sell_weekly` | 1 / week | not measured |
| Dashboards (SQL warehouse) | on view | ~250–300 ms per dataset warm — **measured 2026-11-28 on a build that no longer exists** (42 dates, `scale=1.0`), not re-measured since ([benchmark](benchmark.md)) |

Cost guardrails in the code:
- **No idle compute**: serverless jobs, Auto Loader with `availableNow` (batch), no always-on stream.
- **Skip empty runs**: prod runs hourly 06:30–10:30 to wait for files; once the expected day
  is published, later runs stop after `skip_gate` (ADR-021). Before this, each of those runs
  started every task. The gate needs `expected_lag_days`, which is unset on dev, so this path
  has unit tests but has never been exercised on Databricks.
- **Only prod is scheduled**; test runs only for the CD smoke test (ADR-009).
- **Storage**: weekly OPTIMIZE + VACUUM (7-day retention); Gold keeps at most two batches per
  re-published day (ADR-012).
- `parallel=false` by default. On the 2026-11-30 build parallel mode measured ~12% less wall time
  per date; it has **not** been measured since, and every run on the current build used
  `parallel=false`. It runs several Spark jobs at once, which on serverless is not free.
- **Bounded correction detection**: `daily.find_corrections` used to aggregate `_load_ts` over
  *every* Bronze date on each run with work, so it grew with history. It now only looks back
  `correction_window_days` (default 35, a job parameter) from the Silver watermark — a correction
  older than that was never auto-repairable anyway and needs an operator-driven replay (ADR-023).
  The bundle deployed to dev predates this change, so the 15.4 min above includes an **unbounded**
  correction scan over all 53 Bronze dates — but that is not a cost worth quoting: PR #74 measured
  `find_corrections` at ~2.9 s median whether the window is 35 days, 0 days or the whole history,
  i.e. no saving from bounding it was measurable at this size (`docs/verify_pr52.md`).

To get real numbers on a paid workspace, query the `system.billing.usage` system table filtered
on the job IDs of this bundle (not available on Free Edition).


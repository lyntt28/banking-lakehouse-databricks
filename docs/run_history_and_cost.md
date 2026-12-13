# Run history and operating cost

Moved from the README. How the daily job ran on Databricks Free Edition (serverless), and what it costs in compute time.

## Run on Databricks (Free Edition, serverless)

`bank_dev` was rebuilt from scratch on 2026-11-30 with the current code: **40 business dates**
(12 month-end snapshots 2025-11-30 → 2026-10-31, then daily 2026-11-01 → 2026-11-28), in two
runs of the daily job, all 6 tasks green; two more normal daily runs then added 2026-11-29 and
2026-11-30 (**42 dates**). Every date passed the DQ gate, the reconciliation gate and the atomic
Gold publish.

![Daily job DAG on Databricks](images/databricks_job_dag.png)

| Task | Run 1: 26 dates, `parallel=false` | Run 2: 14 dates, `parallel=true` |
|---|---|---|
| setup | 16s | 15s |
| bronze (Auto Loader, 15 sources) | 3m 50s | 2m 03s |
| silver_gold | 2h 26m 42s (~5.6 min / date) | 1h 08m 57s (~4.9 min / date) |
| dashboard_views | 19s | 24s |
| governance (dry-run on Free Edition) | 9s | 11s |
| table_docs (UC comments) | 4m 20s (first run: writes every comment) | 35s (nothing changed) |

`silver_gold` is the bottleneck: per date, 15 Silver tables and 23 Gold tables, and the cost is
mostly fixed per Spark job / Delta commit, not data volume (a 2-row table takes seconds, see
ADR-020). A normal daily run processes one new date (~5 min). Versus the code before the
refactor (~7.5 min / date): **−27% sequential, −37% with `parallel=true`**; with the later
serving-view change one date took ~4.4 min (single measurement). Step by step in
[docs/benchmark_etl.md](benchmark_etl.md).

## Operating cost

Measured on Databricks Free Edition (serverless), so no bill: costs below are in **compute
time**. Multiply by the DBU rate of serverless jobs for your cloud / region / tier to get money.

**Data size tested** (default generator): ~20k customers, 30k deposit accounts, 12k loans,
~100k core transactions and ~50k card transactions per day, 42 business dates. Nothing larger
has been run, so this repo makes **no claim** about millions or billions of rows per day. At
this size the time per date is dominated by fixed cost per Spark job / Delta commit, not by
volume (ADR-020); how it grows with volume is not benchmarked.

| Workload | Frequency (prod) | Compute time per run |
|---|---|---|
| Daily job, 1 new date (setup → bronze → silver_gold → views → governance → docs) | 1 run that has work / day | ~7–11 min, estimated from measured parts: silver_gold 4.4–5.6 min / date; bronze 2–4 min (timed on multi-date loads, a 1-date load not timed alone); other tasks ~1–2 min |
| Daily job, nothing to do (`skip_gate` → rest excluded) | up to 4 / day | one small notebook task; not measured yet |
| `banking_monitor_daily` | 1 / day | reads `ops.*` only; not measured |
| `banking_maintenance_weekly` (OPTIMIZE / VACUUM) | 1 / week | not measured |
| `banking_ml_cross_sell_weekly` | 1 / week | not measured |
| Dashboards (SQL warehouse) | on view | ~250–300 ms per dataset, warm ([benchmark](benchmark.md)) |

Cost guardrails in the code:
- **No idle compute**: serverless jobs, Auto Loader with `availableNow` (batch), no always-on stream.
- **Skip empty runs**: prod runs hourly 06:30–10:30 to wait for files; once the expected day
  is published, later runs stop after `skip_gate` (ADR-021). Before this, each of those runs
  started all 6 tasks.
- **Only prod is scheduled**; test runs only for the CD smoke test (ADR-009).
- **Storage**: weekly OPTIMIZE + VACUUM (7-day retention); Gold keeps at most two batches per
  re-published day (ADR-012).
- `parallel=false` by default: parallel mode saves ~12% wall time but runs several Spark jobs
  at once; on serverless that is not free.
- **Bounded correction detection**: `daily.find_corrections` used to aggregate `_load_ts` over
  *every* Bronze date on each run with work, so it grew with history. It now only looks back
  `correction_window_days` (default 35, a job parameter) from the Silver watermark — a correction
  older than that was never auto-repairable anyway and needs an operator-driven replay (ADR-023).
  Not yet re-measured on Databricks.

To get real numbers on a paid workspace, query the `system.billing.usage` system table filtered
on the job IDs of this bundle (not available on Free Edition).


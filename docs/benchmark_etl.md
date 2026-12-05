# Daily ETL benchmark (`silver_gold`, per business date)

Dashboard query benchmark: [benchmark.md](benchmark.md).

## Current measurement — `bank_dev` rebuild of 2026-12-04

Measured 2026-12-05 from `bank_dev.ops.pipeline_runs` (wall time per date and layer) and
`bank_dev.ops.task_runs` (time per step), for the 52 business dates that `bank_dev` holds now.

**What was measured.** `bank_dev` was regenerated and rebuilt from scratch on 2026-12-04 at
**`scale=0.3`** (job `regen_landing_fk_fix`: `start_date=2026-11-01`, `days=30`,
`history_months=22`, `scale=0.3`), then rebuilt by job `rebuild_after_fk_fix`. That job is an
ad-hoc 3-task job, **not** the 6-task daily job:

| Task | Duration | Note |
|---|---:|---|
| `bronze` (Auto Loader, 15 sources) | 326 s (5.4 min) | all 52 dates in one `availableNow` batch |
| `backfill_reset` (`05_backfill`, `reset=true` → `00_daily_silver_gold`) | 18 095 s (301.6 min) | 52 dates, one at a time → **5.80 min / date** |
| `dashboard_views` | 26 s | |
| **Total** | **307.5 min** | |

`parallel` was not passed, so the notebook default `parallel=false` applied.

**The code measured here is not this repo's `main`.** Verified 2026-12-05 by exporting the
deployed bundle (`/Workspace/Users/<user>/.bundle/banking-lakehouse/dev/files/`) and diffing it
file by file. It is older than `main` in the pipeline and newer in the generator:

| Deployed file | vs `main` |
|---|---|
| `lakehouse/pipelines/daily.py` (29 lines), `pipelines/silver.py` (59), `control/serving.py` (6) | **older** — deployed `find_corrections` still collects every distinct `_as_of_date` in `bronze.loans`, the unbounded version that ADR-023 replaced |
| `src/02_silver/00_daily_silver_gold.py` | **older** — no `timezone` / `correction_window_days` widget |
| `src/00_setup/05_backfill.py` | differs — deployed passes `timeout 0` to `dbutils.notebook.run` and warns about `max_retries`; not in `main` |
| `src/00_setup/02_generate_sample_data.py` | **newer** — `scale` widget + `sizes`, absent from `main` |
| `data_generator/generate.py` (84 lines), `core.py` (82) | **newer** — uncommitted "calibrated" generator work |
| `lakehouse/pipelines/gold.py`, `gold_steps.py`, `transforms/silver.py` | identical |

Two consequences. The per-step times for `gold:*` are from code identical to `main`; those for
`silver:*` and the correction scan are not. And the `scale=0.3` row counts could only happen
because of the uncommitted generator change — on `main` that parameter does not exist.

**Per date, per layer** (`ops.pipeline_runs`, 52 dates, all `SUCCESS`):

| Layer | Dates | avg s | p50 s | min s | max s |
|---|---:|---:|---:|---:|---:|
| Silver | 52 | 164.1 | 163 | 151 | 218 |
| Gold | 52 | 172.3 | 170 | 161 | 210 |
| **Silver start → Gold finish** | **52** | **340.6 (5.68 min)** | — | 322 | 433 |

The 5.80 min / date from the job task minus the 5.68 min / date from `ops` is the per-date
orchestration outside the two layers (`pending_dates`, writer lock, logging): ~12 s / date.

Month-end history and daily dates cost the same, as expected from a fixed-cost-per-commit
pipeline: Silver 164.3 s (22 month-ends) vs 163.9 s (30 daily); Gold 171.4 s vs 172.9 s.

**Main steps** (`ops.task_runs`, restricted to the `run_id`s of those 52 successful dates — the
table was *not* dropped by `reset=true`, so it also holds rows from the earlier builds of
2026-11-30 … 2026-12-03; unscoped averages mix them):

| Step | Layer | n | avg s | p50 s |
|---|---|---:|---:|---:|
| `gold:publish` | gold | 52 | 112.1 | 110.9 |
| `silver:publish` | silver | 52 | 62.1 | 61.6 |
| `gold:build_stage` | gold | 52 | 25.5 | 24.8 |
| `silver:record_dq` | silver | 52 | 15.5 | 14.9 |
| `gold:cleanup` | gold | 52 | 11.8 | 11.4 |
| `file_manifest` | silver | 52 | 10.7 | 10.1 |
| `gold:gate` | gold | 52 | 10.2 | 9.7 |
| `gold:serving_views` | gold | 52 | 9.9 | 8.9 |
| one Silver table check | silver | 52 each | 3.7 – 8.3 | 3.6 – 7.7 |
| `silver:gate` | silver | 52 | 1.4 | 1.1 |

Slowest and fastest Silver table checks: `card_transactions_hist` 8.3 s, `core_transactions`
7.3 s, `core_accounts` 7.1 s … `card_kpi_source` 3.7 s.

Every one of the 52 dates passed the DQ gate, the reconciliation gate and the atomic Gold
publish: `ops.pipeline_runs` holds 52 `SUCCESS` rows per layer and no `FAILED` row, and
`ops.published_batches` holds exactly one activated batch per date. The worst single DQ rule
failure rate over the 52 dates was 3.139 % (`FAIL` severity, gate is 5 %); 526 537 rows were
quarantined in total.

**Data size behind these numbers** (`scale=0.3`, measured on the tables):

| | Rows |
|---|---:|
| Customers (current SCD2 rows in `silver.core_customers`) | 6 000 |
| Deposit accounts (`silver.core_accounts`, current state, non-`LOAN`) | 69 119 |
| Loan accounts | 3 600 |
| `silver.loan_snapshots` per date (avg over the 30 daily dates) | 3 388 |
| `silver.core_transactions` per date (avg) | 28 664 |
| `silver.card_transactions_hist` per date (avg) | 14 415 |
| `silver.card_transactions_hist` total | 10 072 434 |
| `silver.core_transactions` total | 1 490 696 |
| `bronze.accounts` rows in the last date's file | 73 083 |

The deposit-account count is cumulative: the generator's seed is 9 000 accounts at
`scale=0.3`, and the daily account file grows from 12 663 rows on 2025-01-31 to 73 083 on
2026-11-30 as accounts are opened over the 22 months of history.

## Daily job with no new business date — measured 2026-12-05

Three runs of the deployed daily job (`banking_lakehouse_daily`, job `556028396972216`) on
2026-12-05 at 00:44, 00:48 and 00:59 UTC, each **3.1–3.2 min** end to end, all `SUCCESS`. The
watermark was already at 2026-11-30 and `bank_dev` has no landing data after it, so `silver_gold`
found nothing pending and every task ran against an unchanged catalog:

| Task | Duration |
|---|---:|
| `skip_gate` | 13–16 s |
| `setup` | 11–13 s |
| `bronze` (Auto Loader, no new file) | 62–69 s |
| `silver_gold` (nothing pending) | 23–24 s |
| `dashboard_views` | 19–20 s |
| `governance` (dry-run) | 12–13 s |
| `table_docs` | 37–39 s |
| **Total** | **3.1–3.2 min** |

Two things this is *not*:

- It is **not** the ADR-021 skip path. `skip_gate` only computes an expected date when
  `expected_lag_days` is set, and it is unset on dev, so `has_work` was `true` and nothing was
  excluded. The skip path has unit tests (`tests/test_skip_gate.py`) and no Databricks measurement.
- It is **not** a 1-new-date run. Adding 5.7 min of `silver_gold` to the 3.2 min above gives a
  **rough ~9 min** estimate for a daily run that does process one date, but `bronze` would also be
  slower (it would have files to read), so treat it as a floor, not a measurement.

The `table_docs` task in these runs is also what restored the table and column comments that the
2026-12-04 rebuild had dropped with its `reset=true`.

## Not re-measured after the 2026-12-04 rebuild

These numbers were measured on the **previous** `bank_dev` build (2026-11-30: 42 dates,
generator `scale=1.0`). The data they were measured on no longer exists, and the current build
is a different scale, so they are **not** comparable to the table above and are kept only as a
record of what was measured then:

| | Before refactor | After, `parallel=false` | After, `parallel=true` |
|---|---:|---:|---:|
| Code | `main` before PR #48 | `6b71a57` | `6b71a57` |
| Dates measured | 45 runs | 26 (12 month-end + 14 daily) | 14 daily |
| Silver per date (avg) | 223 s | 153 s | 133 s |
| Gold per date (avg) | 224 s | 171 s | 151 s |
| **Total per date** | **~7.5 min** | **~5.4 min (−27%)** | **~4.7 min (−37%)** |

Also from that build, and **not** re-measured:

- The step table for before / `parallel=false` / `parallel=true`, i.e. the claim that
  `parallel=true` saves a further ~12 %. The 2026-12-04 rebuild ran `parallel=false` only, so
  there is no `parallel=true` measurement on the current data at all.
- `12f538f` (serving views: one hash lookup per day instead of one metastore call per view):
  measured on a single date (2026-11-30, `parallel=true`), `gold:serving_views` 21.5 s → 8.8 s,
  Gold 151 s → 129 s, whole date ≈ 4.4 min. The current build's `gold:serving_views` average of
  9.9 s (p50 8.9 s) is consistent with the post-change figure, but it is a different scale and
  was never compared against the pre-change code on this data.
- The −27 % / −37 % refactor gain. Reproducing it would need the pre-refactor code run against
  the same `scale=0.3` landing data.

## Re-run on any catalog

```sql
-- wall time per date and layer
WITH r AS (SELECT as_of_date, layer, run_id, min(started_at) s, max(finished_at) f
           FROM bank_dev.ops.pipeline_runs GROUP BY ALL HAVING max(finished_at) IS NOT NULL)
SELECT layer, count(*) dates, round(avg(unix_timestamp(f) - unix_timestamp(s)), 1) avg_s
FROM r GROUP BY layer;

-- time per step, restricted to the runs that actually published a date
-- (ops.task_runs survives `reset=true` and keeps rows from earlier builds)
WITH ok AS (SELECT DISTINCT run_id FROM bank_dev.ops.pipeline_runs WHERE status = 'SUCCESS')
SELECT t.layer, t.step, count(*) n, round(avg(t.duration_s), 1) avg_s
FROM bank_dev.ops.task_runs t JOIN ok ON t.run_id = ok.run_id
WHERE t.duration_s IS NOT NULL GROUP BY ALL ORDER BY avg_s DESC;
```

How to read any of it: the time is dominated by fixed cost per Spark job / Delta commit, not by
data volume — a 2-row table still takes seconds (ADR-020). That is also why dropping the
generator from `scale=1.0` to `scale=0.3` barely moved the per-date time (~5.4 → ~5.7 min
measured, different code revision as well), and why this repo makes no claim about how the
pipeline scales to large volumes.

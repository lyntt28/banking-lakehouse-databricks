# Daily ETL benchmark (`silver_gold`, per business date)

Dashboard query benchmark: [benchmark.md](benchmark.md).

> Since these runs, parallel mode (ADR-020) and the bounded correction window (ADR-023) were
> removed: the daily job runs its steps one at a time, as in every `parallel=false` run below, and
> scans every processed date for corrections.

All numbers below were measured on 2026-12-05 against `bank_dev`, from
`ops.pipeline_runs` (wall time per date and layer), `ops.task_runs` (time per step) and the
Databricks job run history.

## What `bank_dev` holds

**53 business dates, 2025-01-31 → 2026-12-01**: 22 month-end snapshots (2025-01-31 → 2026-10-31)
and 31 consecutive daily dates (2026-11-01 → 2026-12-01). `ops.pipeline_runs` holds 53 `SUCCESS`
rows for Silver and 53 for Gold with no `FAILED` row; `ops.published_batches` holds exactly one
activated batch per date. Worst single DQ rule failure rate over the 53 dates: 3.056 % (`FAIL`
severity) and 3.667 % (`WARN`), against a 5 % gate.

It was built in three steps on 2026-12-05, all at generator `scale=0.3`:

| Step | Job | Duration |
|---|---|---:|
| Regenerate landing, 52 dates ("calibrated" generator) | `regen_landing_calibrated` | 11.8 min |
| Rebuild Bronze + Silver + Gold from scratch | `rebuild_calibrated`: `bronze` 182 s → `backfill_reset` (`reset=true`) 313.8 min → `dashboard_views` 35 s | 317.4 min |
| Generate 2026-12-01 (`days=31`) and process it with the **real daily job** | `claude_gen_day31_20261201` 11.9 min, then `banking_lakehouse_daily` | 15.4 min |

`parallel` was never passed, so the notebook default `parallel=false` applied throughout.

**The code measured is not this repo's `main`.** Verified 2026-12-05 by exporting the deployed
bundle (`/Workspace/Users/<user>/.bundle/banking-lakehouse/dev/files/`) and diffing it file by
file. It is older than `main` in the pipeline and newer in the generator:

| Deployed file | vs `main` |
|---|---|
| `lakehouse/pipelines/daily.py` (29 lines), `pipelines/silver.py` (59), `control/serving.py` (6) | **older** — the deploy came from branch `claude/zealous-carson-ji9ud1`, which forked before PR #52, so `find_corrections` still collects every distinct `_as_of_date` in `bronze.loans` (identified in PR #74) |
| `src/02_silver/00_daily_silver_gold.py` | **older** — no `timezone` / `correction_window_days` widget, so the job parameters of those names are passed but never read |
| `src/00_setup/05_backfill.py` | differs — deployed passes `timeout 0` to `dbutils.notebook.run`; not in `main` |
| `src/00_setup/02_generate_sample_data.py` | **newer** — `scale` widget + `sizes`, absent from `main` |
| `data_generator/generate.py` (84 lines), `core.py` (82) | **newer** — the "calibrated" generator, committed on `claude/zealous-carson-ji9ud1` (no open PR, 40 commits behind `main`). The deployed copy is a further iteration: `core.py` differs from that branch by 53 lines, so part of it is on the workspace only |
| `lakehouse/pipelines/gold.py`, `gold_steps.py`, `transforms/silver.py` | identical |

So the `gold:*` step times come from code identical to `main`; the `silver:*` times and the
correction scan do not. The unbounded scan is not a material distortion of the 15.4 min, though:
PR #74 measured `find_corrections` at ~2.9 s median whether bounded to 35 days, 0 days or the
whole history (`docs/verify_pr52.md`). And `scale=0.3` was only possible because of the generator
change, which is committed on `claude/zealous-carson-ji9ud1` but not on `main`.

## Per business date, backfill (52 dates, `parallel=false`)

| Layer | Dates | avg s | p50 s | min s | max s |
|---|---:|---:|---:|---:|---:|
| Silver | 53 | 170.8 | 168 | 160 | 211 |
| Gold | 53 | 179.6 | 177 | 166 | 223 |
| **Silver start → Gold finish** | **53** | **355.0 (5.92 min)** | — | — | — |

The `backfill_reset` task itself took 313.8 min for 52 dates = **6.03 min / date**; the 0.1 min
gap per date over the 5.92 min above is the per-date orchestration outside the two layers
(`pending_dates`, writer lock, logging).

**Main steps** (`ops.task_runs`, restricted to the `run_id`s of the 53 successful dates — the
table is *not* dropped by `reset=true`, so it also holds rows from the earlier builds of
2026-11-30 … 2026-12-04; unscoped averages mix them):

| Step | Layer | n | avg s | p50 s |
|---|---|---:|---:|---:|
| `gold:publish` | gold | 53 | 117.1 | 116.0 |
| `silver:publish` | silver | 53 | 64.1 | 63.4 |
| `gold:build_stage` | gold | 53 | 26.7 | 26.0 |
| `silver:record_dq` | silver | 53 | 16.5 | 16.1 |
| `gold:cleanup` | gold | 53 | 12.3 | 12.2 |
| `file_manifest` | silver | 53 | 10.7 | 10.5 |
| `gold:gate` | gold | 53 | 10.5 | 10.4 |
| `gold:serving_views` | gold | 53 | 10.1 | 9.0 |
| one Silver table check | silver | 53 each | 3.8 – 8.6 | 3.8 – 7.9 |
| `silver:gate` | silver | 53 | 1.4 | 1.3 |

Slowest and fastest Silver table checks: `card_transactions_hist` 8.6 s, `core_transactions`
7.6 s, `card_statements_hist` / `core_accounts` 7.1 s … `card_kpi_source` 3.8 s.

## Daily job, one new business date — measured

The first measurement of the deployed 8-task daily job processing a genuinely new date. Landing
for 2026-12-01 was generated, then `banking_lakehouse_daily` was run once with its defaults
(`as_of_date=""`, `parallel=false`). Total **15.4 min**, all tasks `SUCCESS`:

| Task | Duration |
|---|---:|
| `skip_gate` | 16 s |
| `has_work` (condition task) | 1 s |
| `setup` | 15 s |
| `bronze` (Auto Loader, only the new date's files) | 136 s |
| `silver_gold` (one date) | 446 s |
| `dashboard_views` | 23 s |
| `governance` (dry-run) | 13 s |
| `table_docs` | 269 s |
| **Total** | **15.4 min** |

Two caveats that make 15.4 min an over-estimate of a steady-state day:

- `table_docs` 269 s is the **first run after a rebuild**: `reset=true` had dropped every Silver,
  Gold and serving table, so it wrote every comment again. Measured at 37–39 s on three runs
  where nothing had changed. That alone is ~3.8 min of the 15.4.
- Substituting the steady-state `table_docs` gives a **steady-state daily run of ≈ 11.5 min**.
  That figure is arithmetic, not a measurement.

Inside the 446 s `silver_gold` task, `ops.pipeline_runs` attributes 209 s to Silver and 194 s to
Gold for 2026-12-01 — 403 s of layer work, leaving **43 s** for notebook startup, `pending_dates`,
the writer lease and `find_corrections`. The date itself cost 403 s against the 355 s average of
the backfill, i.e. a single date in the daily job is ~14 % more expensive than the same date
inside a 52-date backfill, which amortises startup and runs with warm caches.

## Daily job with no new business date — measured

Three runs on 2026-12-05 at 00:44, 00:48 and 00:59 UTC, each **3.1–3.2 min**, all `SUCCESS`. The
watermark was already at the latest landing date, so `silver_gold` found nothing pending and every
task still ran against an unchanged catalog: `skip_gate` 13–16 s, `setup` 11–13 s, `bronze` 62–69 s
(Auto Loader finds no new file), `silver_gold` 23–24 s, `dashboard_views` 19–20 s, `governance`
12–13 s, `table_docs` 37–39 s.

This is **not** the ADR-021 skip path. `skip_gate` only computes an expected date when
`expected_lag_days` is set, and it is unset on dev, so `has_work` was `true` and nothing was
excluded. The skip path has unit tests (`tests/test_skip_gate.py`) and no Databricks measurement.

## Data size behind these numbers

Generator `scale=0.3` with the "calibrated" generator, counted on the tables on 2026-12-05:

| | Rows |
|---|---:|
| Customers (current SCD2 rows in `silver.core_customers`) | 6 489 |
| Deposit accounts (`silver.core_accounts`, current state, non-`LOAN`) | 9 795 |
| Loan accounts | 3 600 |
| `silver.loan_snapshots` per date (avg over the 31 daily dates) | 3 384 |
| `silver.core_transactions` per date (avg) | 28 676 |
| `silver.card_transactions_hist` per date (avg) | 14 413 |
| `silver.core_transactions` total | 1 519 782 |
| `silver.card_transactions_hist` total | 10 088 053 |

The deposit-account count changed sharply with the "calibrated" generator: it was **69 119** on
the 2026-12-04 build and is **9 795** now, close to the 9 000 seed at this scale. On the old
generator the daily account file grew from 12 663 rows on 2025-01-31 to 73 083 on 2026-11-30, i.e.
accounts accumulated without bound; `bronze.accounts` fell from 3 064 422 rows to 690 369 across
the change. Per-date transaction volumes were unaffected (28.7k core, 14.4k card).

## Not measured

- **`parallel=true`.** Every run on the current build used `parallel=false`. The ~12 % gain was
  measured on the 2026-11-30 build and is not reproduced here; the mode was removed later
  (ADR-020).
- **The ADR-021 skip path**, as above.
- **How any of this scales with volume.** The time per date is dominated by fixed cost per Spark
  job / Delta commit, not by data volume (ADR-020) — which is why cutting the generator from
  `scale=1.0` to `scale=0.3`, and later cutting the account count by 85 %, barely moved the
  per-date time (5.4 → 5.7 → 5.9 min across three builds, on three different code revisions).
  Nothing larger than the `scale=1.0` build (~20k customers) has ever been run.

## Superseded numbers

Measured on earlier builds whose data no longer exists. Kept as a record, not comparable to the
tables above. The `parallel=true` column is history: that mode no longer exists.

| | Before refactor | After, `parallel=false` | After, `parallel=true` |
|---|---:|---:|---:|
| Code | `main` before PR #48 | `6b71a57` | `6b71a57` |
| Build | 2026-11-30, 42 dates, `scale=1.0` | same | same |
| Dates measured | 45 runs | 26 (12 month-end + 14 daily) | 14 daily |
| Silver per date (avg) | 223 s | 153 s | 133 s |
| Gold per date (avg) | 224 s | 171 s | 151 s |
| **Total per date** | **~7.5 min** | **~5.4 min (−27%)** | **~4.7 min (−37%)** |

Also from that build: `12f538f` (serving views, one hash lookup per day instead of one metastore
call per view) measured on a single date — `gold:serving_views` 21.5 s → 8.8 s, whole date
≈ 4.4 min. The current build's `gold:serving_views` average of 10.1 s (p50 9.0 s) is consistent
with the post-change figure, but was never compared against the pre-change code on this data.
Reproducing the −27 % / −37 % comparison would need the pre-refactor code run against the same
`scale=0.3` landing data.

And from the 2026-12-04 build (52 dates, pre-"calibrated" generator, superseded by the table
above): Silver 164.1 s, Gold 172.3 s, 340.6 s per date; `backfill_reset` 301.6 min for 52 dates.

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

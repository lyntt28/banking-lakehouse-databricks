# Verifying PR #52 on Databricks (dev)

PR #52 changed two behaviours that until now had only been covered by local Spark tests:

- **(a)** `daily.find_corrections` only looks for corrected files inside a window of
  `correction_window_days` (job parameter, default 35) counted back from the Silver watermark,
  instead of comparing every Bronze date on every run (ADR-023).
- **(b)** `silver.bronze_dates` takes the date spine from **every required Bronze feed** in one
  Spark job instead of reading `bronze.loans` alone. A date where the source sent everything
  except `loans` now enters the plan and stops at `SourceFilesMissing` instead of being skipped.

Everything below was run against `bank_dev` on Databricks Free Edition (serverless) on
**2026-12-05**, with the bundle deployed from this branch (`databricks bundle deploy -t dev`).

Workspace state at the start: Silver watermark `2026-11-30`, 52 business dates in Bronze
(22 month-end snapshots `2025-01-31 … 2026-10-31` plus `2026-11-01 … 2026-11-30`),
16.2M Bronze rows across the 12 required feeds, nothing pending.

**Which code ran, and why these numbers cannot be re-run as-is.** Everything here was measured
between **00:31 and 01:02 UTC** on 2026-12-05, against the bundle deployed from this branch
(post-#52). Two independent facts pin that down: the benchmark notebook imported
`calendar.correction_window_start` and constructed `SilverConfig(correction_window_days=…)` from
the *deployed* package — both exist only after #52 — and the missing-`loans` run failed with
`SourceFilesMissing` for a date the pre-#52 loans-only spine cannot even plan.

At **07:23 UTC the same day** another session deployed `bank_dev` from branch
`claude/zealous-carson-ji9ud1`, which forked before #52 and never merged `main`
(`git merge-base --is-ancestor e8ae42f a8213b2` is false, and the deployed `silver.py` blob
matches that branch's commits exactly), and then regenerated the catalog's data at a different
scale — `ops.pipeline_runs` was empty again at 07:49. So `main` contains #52, but the code
deployed to `bank_dev` after 07:23 does not, and the dataset the table above describes no longer
exists. Reproducing these numbers needs a fresh `bundle deploy -t dev` from a post-#52 commit
and a known dataset; the measurement harness is described at the end of this file.

## (a) Bounded correction window — ran, but **no measurable saving**

### What could not be measured

`ops.task_runs` holds no row for planning. `StepRecorder` is created inside
`silver.run_day` / `gold.run`, i.e. *after* a date has been chosen, so `find_corrections`,
`bronze_dates`, `pending_dates` and `gold_missing_days` are never recorded as steps. The
"planning step" the PR description talks about does not exist as a measurable step in
`ops.task_runs` — **not measurable from that table**, by construction, before or after PR #52.

Comparing the `silver_gold` **task** duration against runs before 2026-12-02 does not work
either: the last `banking_lakehouse_daily` runs are from 2026-11-30 (289 s, 390 s), and each of
them processed one or more business dates end to end, so planning is a few percent of a number
dominated by Silver + Gold work. The dataset was also regenerated between 2026-12-02 and
2026-12-04 (42 dates → 52 dates, different row counts), so those numbers are not comparable at
all. **Not verifiable as a before/after comparison** — the honest substitute is the controlled
A/B below, which keeps code and data fixed and changes only the window.

### Controlled A/B on the same code and the same data

`correction_window_days` is a job parameter, so the pre-#52 behaviour of `find_corrections`
(compare every Bronze date) can be reproduced on the merged code by making the window larger
than the history. `window=100000` ⇒ scan from 1753-02-14, i.e. the whole table.

`find_corrections()` called directly, 6 repetitions, interleaved in one session
(seconds per call):

| `correction_window_days` | scans dates from | calls | min | median | max |
|---|---|---:|---:|---:|---:|
| 100000 (≡ pre-#52, whole history) | 1753-02-14 | 6 | 2.76 | 2.90 | 3.14 |
| 35 (the new default) | 2026-10-26 | 6 | 2.60 | 3.05 | 3.33 |
| 0 (watermark date only) | 2026-11-30 | 6 | 2.43 | 2.63 | 2.95 |

Whole-job `silver_gold` task duration, nothing pending (no date processed):

| run | `correction_window_days` | `silver_gold` |
|---|---|---:|
| 377718350558701 | 35 (default) | 36 s (first run of the session, cold) |
| 1037664119682468 | 100000 | 22 s |
| 563862401829498 | 35 | 22 s |

**Conclusion.** At this data size the window makes no difference anyone can measure: the
ranges overlap, and the unbounded run was not slower than the bounded one. The cost of
`find_corrections` is dominated by the fixed cost of 12 table scans, a union and one Spark job,
not by the number of dates in the window — the same "cost is commit/job-bound, not volume-bound"
effect already measured in [benchmark_etl.md](benchmark_etl.md). The window covers 31 of the 52
dates here, so this dataset cannot show the growth-with-history that ADR-023 argues against
either; that claim remains unverified, not disproved.

### Cost of (b) on the same step

`bronze_dates()` called directly, 6 repetitions each (seconds per call):

| | calls | min | median | max |
|---|---:|---:|---:|---:|
| new: all 12 required feeds in one job | 6 | 3.40 | 3.56 | 3.62 |
| old: `bronze.loans` only | 6 | 0.41 | 0.44 | 0.45 |

So **the net effect of PR #52 on the planning work is about +3 s per run, not a saving**: the
bounded correction window gives back nothing measurable, and the wider date spine costs ~3 s.
That is a fair price for (b) — it buys the correctness property proven below — but the
performance part of the ADR-023 rationale is not what was observed here.

## (b) Date spine from every required feed — **proven**

A landing date `2026-12-01` (the day after the watermark) was created with every required feed
except `loans`: the files of `2026-11-30` were copied for the other 11 feeds, and
`landing/raw_files/loans/as_of_date=2026-12-01` was left absent.

What the two code paths plan for that date (both computed on the workspace, after Bronze
ingestion):

```
silver watermark             : 2026-11-30
bronze_dates NEW (all feeds) : n = 53  max = 2026-12-01
bronze_dates OLD (loans only): n = 52  max = 2026-11-30
dates only the NEW code sees : ['2026-12-01']
plan from NEW bronze_dates   : ['2026-12-01']
plan from OLD bronze_dates   : []          <-- the date would have been skipped silently
```

`ops.file_manifest` for `2026-12-01` (written by the Silver manifest step):

| table_name | required | status | file_count | rows |
|---|---|---|---:|---:|
| `loan_snapshots` | true | **MISSING** | 0 | 0 |
| the other 11 required feeds | true | ARRIVED | 1 (9 for `card_kpi_source`) | 45 … 73 083 |
| `ref_branches`, `ref_products`, `ref_targets` | false | NOT_SENT | 0 | 0 |

`ops.pipeline_runs` (job run 366715253348938, `silver_gold` task failed, the two rows are the
task's two attempts):

| as_of_date | layer | status | message |
|---|---|---|---|
| 2026-12-01 | silver | RUNNING | |
| 2026-12-01 | silver | **FAILED** | `SourceFilesMissing: 2026-12-01: thiếu file nguồn ['loan_snapshots'] (chờ file về)` |
| 2026-12-01 | silver | RUNNING | |
| 2026-12-01 | silver | **FAILED** | `SourceFilesMissing: 2026-12-01: thiếu file nguồn ['loan_snapshots'] (chờ file về)` |

No Gold row for `2026-12-01`, the Silver watermark stayed at `2026-11-30`, and
`dashboard_views` / `governance` / `table_docs` were skipped. The date was **not** silently
passed over, which is exactly what the change promised.

### Cleanup

The landing directories for `2026-12-01` (11 feeds), the Bronze rows they produced
(130 696 rows across 11 tables) and the `ops.pipeline_runs` (4), `ops.task_runs` (2) and
`ops.file_manifest` (15) rows for that date were deleted. A probe afterwards shows the workspace
back to watermark `2026-11-30`, 52 dates, empty plan, and a following
`banking_lakehouse_daily` run is green again.

One residue is **not** cleaned and cannot be cleaned selectively: the Auto Loader checkpoints
under `/Volumes/bank_dev/ops/checkpoints/bronze/*` still record the 11 copied files as
processed. If a real `2026-12-01` delivery ever lands on `bank_dev` under the same file paths it
will not be re-ingested; the remedy is the existing Bronze reset / replay path for that date.
Deleting a checkpoint is not an option because the next `availableNow` run would re-ingest the
whole history and double the Bronze rows.

## Side finding: `bronze_dates` breaks on serverless `client.2.5`

`bronze_dates` uses `reduce(DataFrame.unionByName, dfs)` — the *unbound* classic
`pyspark.sql.DataFrame` method. Under Spark Connect that reaches `self._jdf` on a
`pyspark.sql.connect.dataframe.DataFrame`:

| serverless environment | pyspark | `reduce(DataFrame.unionByName, …)` | `bronze_dates` |
|---|---|---|---|
| `client.6.6` (what the job tasks get today) | 4.3.0.dev0 | works | OK, 52 dates |
| `client.2.5` (what `jobs/runs/submit` got here) | 3.5.0 | `PySparkAttributeError [JVM_ATTRIBUTE_NOT_SUPPORTED]` on `_jdf` | fails |

The daily job was unaffected on this workspace, and local CI (classic pyspark 3.5.3) is
unaffected too, so this was latent rather than live.

**Fixed on `main` while this verification was running**: PR #73 added
`lakehouse.common.frames.union_all` (reduce over the *bound* `unionByName`) and a guard against
the unbound-classic-method pattern. That fix is not what was measured above — the numbers in
this file come from the pre-#73 `reduce(DataFrame.unionByName, …)` code — and **the fix itself
has not been re-run on Databricks**.

## How to reproduce

The helper notebooks used here (`landing_ops`, `bench`, `envprobe`) were throwaway and have been
removed from the workspace; they are not part of the repo. What they did:

- `probe` — compute `watermark`, `bronze_dates` (new) vs a loans-only query (old) and
  `pending_dates` for both.
- `make_gap day=<D> src_day=<S> omit=loans` — copy the landing files of `S` to `D` for every
  required feed except `loans`.
- `bench windows=100000,35,0 reps=6` — time `find_corrections` per window and `bronze_dates`
  new vs old, interleaved in one session.
- `cleanup day=<D>` — remove the landing files, Bronze rows and `ops.*` rows for `D`.

They must run as a **job** task (`jobs/create` + `run-now`), not `jobs/runs/submit`, for the
reason in the table above.

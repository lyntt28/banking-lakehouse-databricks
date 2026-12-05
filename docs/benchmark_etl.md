# Daily ETL benchmark (`silver_gold`, per business date)

Dashboard query benchmark: [benchmark.md](benchmark.md).

Source: `ops.pipeline_runs` (wall time per date and layer) and `ops.task_runs` (time per step),
2026-11-30. Each column is a full rebuild of Silver + Gold from Bronze, one date at a time.

> ⚠️ **These numbers are stale and have NOT been re-measured since ADR-026.** That change
> writes `silver.core_accounts`, `card_master` and `ins_policies` as a daily snapshot
> (`replace_day`) instead of a MERGE of current state, which adds roughly **3 Delta commits per
> business date** (~38 → ~41) in `silver:publish`, and makes every Gold read of those tables
> filter on `as_of_date` (cheap once the tables are clustered on it, `admin/maintenance.py` —
> also not measured). Since the table below shows the per-date cost is dominated by the number
> of commits, not by volume, expect `silver:publish` and the total per date to be **higher**
> than shown. Re-measure with the command at the bottom of this page after the one-off replay
> on a workspace, and replace this box with the new column.

| | Before refactor | After, `parallel=false` | After, `parallel=true` |
|---|---:|---:|---:|
| Code | `main` before PR #48 | `6b71a57` | `6b71a57` |
| Dates measured | 45 runs | 26 (12 month-end + 14 daily) | 14 daily |
| Silver per date (avg) | 223 s | 153 s | 133 s |
| Gold per date (avg) | 224 s | 171 s | 151 s |
| **Total per date** | **~7.5 min** | **~5.4 min (−27%)** | **~4.7 min (−37%)** |

Main steps (avg seconds per date):

| Step | Before | `parallel=false` | `parallel=true` | Note |
|---|---:|---:|---:|---|
| gold:publish | 107.8 | 105.8 | 83.1 | loan / deposit / card branches write in parallel |
| silver:publish | 59.2 | 56.4 | 64.9 | |
| gold:build_stage | 22.9 | 22.3 | 23.8 | |
| gold:serving_views | – | 22.7 | 21.5 | not logged as a step before; ~1 metastore call per view |
| silver:record_dq | – | 14.4 | 15.6 | DQ results + quarantine written once per date (was per table) |
| one Silver table check | 9–16 | 4–8 | 11–16 | in parallel each check is slower, but they overlap |

How to read it:

- The time is dominated by fixed cost per Spark job / Delta commit, not by data volume (a
  2-row table takes seconds). The refactor gains come from fewer writes per date (DQ outputs
  written once, not per table) and fewer metadata round trips.
- `parallel=true` saves a further ~12%: Silver checks of the same foreign-key level and the 3
  Gold branches overlap, but on serverless each individual job gets slower when several run
  at once, so the gain is far below the number of threads.
- `12f538f` (serving views: one hash lookup per day instead of one metastore call per view),
  measured on one more date (2026-11-30, `parallel=true`): `gold:serving_views` 21.5 s → 8.8 s,
  Gold 151 s → 129 s, whole date (Silver 133 s + Gold 129 s) ≈ 4.4 min. The first run after
  deploying it took 51 s for that step: the hash table starts empty, so every view is created
  once. One date only, so read it as an indication, not an average.
- Re-run on any catalog:

```sql
-- wall time per date and layer
WITH r AS (SELECT as_of_date, layer, run_id, min(started_at) s, max(finished_at) f
           FROM bank_dev.ops.pipeline_runs GROUP BY ALL HAVING max(finished_at) IS NOT NULL)
SELECT layer, count(*) dates, round(avg(unix_timestamp(f) - unix_timestamp(s)), 1) avg_s
FROM r GROUP BY layer;
-- time per step
SELECT layer, step, round(avg(duration_s), 1) avg_s
FROM bank_dev.ops.task_runs WHERE duration_s IS NOT NULL GROUP BY ALL ORDER BY avg_s DESC;
```

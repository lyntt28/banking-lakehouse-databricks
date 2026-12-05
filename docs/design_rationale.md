# Design rationale

Why this pipeline is built the way it is. Each answer points at the code and, where the choice
had alternatives worth rejecting, at the ADR that records them ([decisions.md](decisions.md)).
The companion documents are [runbook.md](runbook.md) (how to operate it),
[incident_runbook.md](incident_runbook.md) (what to do when it breaks),
[star_schema.md](star_schema.md) and [data_dictionary.md](data_dictionary.md) (what the tables
mean).

## 1. Architecture

**Why three layers?** Bronze keeps the source extract byte-for-byte (plus load metadata) so any
later layer can be rebuilt without asking the source again — the remedy for a past date whose
reference or SCD2 state is wrong (ADR-026). Silver is the cleaned, typed, validated, deduplicated version: one
definition of a customer, an account, a loan. Gold is shaped for consumption — a Kimball star
schema plus aggregate marts for BI, and a point-in-time feature table for ML. Layering exists so
that a logic change costs a rebuild, not a re-extract. ADR-001.

**Why Delta and not plain Parquet?** The transaction log: ACID commits, `MERGE` / `UPDATE` /
`DELETE`, time travel, schema enforcement, `OPTIMIZE` and liquid clustering. Three mechanisms here
depend on it directly: `MERGE` for upserts and SCD2 (`common/scd2.py`), `replaceWhere` to rewrite
exactly one business date (`common/delta_io.py`), and `RESTORE TABLE ... TO VERSION AS OF` as the
rollback for a publish that failed halfway (`control/rollback.py`).

**Why is every Bronze column a string?** A row whose date or amount is malformed must still be
*kept*, not lost at read time. Typing happens in Silver with `try_cast` / `try_to_timestamp`, so a
bad value becomes NULL and is caught by a named DQ rule instead of failing the job — which matters
because Databricks serverless runs with ANSI mode on, where a plain `CAST` on a bad value aborts
the whole job. ADR-005.

**Why does Gold have two shapes?** BI needs conformed dimensions and pre-aggregated marts at a
fixed grain; ML needs one row per customer per `as_of_date` with no label leakage. Same Silver,
two different denormalisations. ADR-016, ADR-011.

**Why not Lakeflow Declarative Pipelines (DLT)?** Four requirements it cannot express: an atomic
publish across 23 tables behind one activation pointer; a gate that decides whether Gold is
written *at all* by reconciling against the source's own summary files; a writer lease shared with
jobs outside the pipeline (maintenance, backfill, manual runs); and planning driven by a business
calendar with an SLA rather than by arriving data. Plus everything here runs on local Spark in CI.
ADR-024 states the trade-off: without the atomic-publish requirement, DLT would be the smaller
answer.

## 2. Ingestion and idempotency

**Auto Loader instead of `spark.read`.** Auto Loader keeps a checkpoint of the files it has
already consumed, so re-running the Bronze task reads only new files and never doubles rows.
`cloudFiles.schemaEvolutionMode=rescue` puts unexpected or renamed columns into `_rescued_data`
rather than failing the stream — and a `critical` DQ rule then fails the day on a non-NULL
`_rescued_data`, so source schema drift is loud instead of silent (`transforms/bronze.py`,
`SCHEMA_DRIFT`).

**`availableNow` instead of a continuous stream.** Streaming semantics (checkpoints, exactly-once
file handling) with batch economics: process every new file, then stop. No idle compute between
daily runs.

**What "idempotent" means here, mechanism by mechanism.** Bronze: the Auto Loader checkpoint.
Silver: `MERGE` on the business key, insert-only `MERGE` for immutable transactions, SCD2 compared
on a row hash, and `replaceWhere` for per-date snapshots. The day's DQ results and quarantine are
rewritten per date, not appended. Gold: a whole new batch is written and then activated, so
re-running a date produces a new batch rather than mutating the old one. `tests/test_delta_io.py`
asserts that running twice changes no row counts. ADR-006, ADR-012.

**Why re-run a date at all?** Because the remedy for almost everything — a late file, a corrected
file, a bug in a transform — is "run that date again". The design is therefore organised around
making a re-run provably harmless, not around avoiding one.

## 3. Data quality

**The gate.** A rule is a SQL boolean expression over the typed Silver candidate; `TRUE` means the
row is valid. `FAIL` rows go to `ops.dq_quarantine` with the list of rules they broke; `WARN` rows
continue and are only recorded. Each `FAIL` rule has its own stop threshold: key rules (NULL or
duplicate primary key) and source schema drift are `critical` at 0% — one bad row stops the date —
and the rest fall back to the pipeline default of 5%. Nothing is written to `silver` until every
table of the date has passed, so a failure on the fifth table leaves the first four untouched.
`transforms/dq.py`, `pipelines/silver.py`, ADR-002.

**Why keep bad rows instead of dropping them?** Three reasons, in order of weight: row counts must
reconcile with the source (`bronze = silver + quarantine + exact duplicates + rows of superseded
files`, checked on every run); the source has to be told exactly which rows were rejected; and the
rows are needed to reprocess once the source corrects them. A dropped row is an unexplainable gap
in a balance total.

**Duplicates, two kinds.** Rows identical in every column (the same file delivered twice) are
dropped and counted as `exact_dupes`. Rows that share the business key but differ in content are
*both* quarantined: there is no basis to pick a winner, and picking silently would make a balance
wrong. ADR-005.

**A grain that is not unique.** `card_overdue_source` has rows sharing the assumed key but no
fully identical rows. Quarantining them as duplicates would silently drop balances, so the rule
was removed until the source contract confirms the grain; Silver writes the date with
`replace_day` and Gold sums by grain, with an exact Silver = Gold reconciliation in the publish
gate. ADR-014.

**Reconciling against the source, not against ourselves.** Gold recomputes each KPI from detail
rows and compares it with the summary file the core banking system produced on its own side
(`card_kpi`, `deposit_summary`), per metric and **per branch** — a total can match while two
branches are wrong by opposite amounts. All money comparisons use `Decimal`. A `MISMATCH` fails
the job before anything reaches the serving views. ADR-007.

**Watching the rules, not just the gate.** A rule that drifts from 0.5% to 4% failures never trips
a 5% gate but means the source is degrading. `banking_monitor_daily` compares each rule's newest
failure rate against the median of its own previous runs (`control/monitor.py`) and fails — and
therefore emails — on a spike, and separately on stale Gold.

## 4. Data modelling

**SCD1 vs SCD2.** SCD1 overwrites and loses history. SCD2 keeps versions with
`valid_from` / `valid_to` / `is_current`, which is required whenever a report about the past must
use the attribute value *as it was then* — a customer's segment or branch. Customers are SCD2;
transactions are immutable facts and are append-only. ADR-003.

**SCD2 in a single MERGE.** The staging set duplicates each changed record: one row matches the
key and closes the current version, one row carries `merge_key = NULL` and is therefore inserted
as the new version. Change detection is a `row_hash` comparison, so an unchanged delivery writes
nothing. Semantics are *daily snapshot*: at most one version per customer per date, intervals
never overlap, so an as-of join returns exactly one row (`common/scd2.py`).

**Fact grain, and why it is written down.** `loan_fact_daily` is one loan per date (periodic
snapshot); `core_fact_transaction` is one transaction (transaction fact). The distinction decides
what may be summed: an end-of-day balance must not be added across dates, a transaction amount
must. Every fact's grain, keys and measures are in [star_schema.md](star_schema.md) and asserted
in `tests/test_star_schema.py`. ADR-016.

**Marts read facts, never Silver.** Before ADR-016, each mart re-derived its own keys and
attributes from Silver, so two marts could disagree. Now facts own the keys and the as-of customer
version, and marts aggregate facts; tests prove mart-from-fact equals mart-from-Silver.

**Stock vs flow, and incomplete periods.** A month-to-date average computed over whatever dates
happen to exist is a wrong number presented confidently. Deposit MTD averages are computed
incrementally and carry a `monthly_avg_complete` flag; card monthly flows carry `flow_complete` /
`ytd_complete`. An incomplete period renders as `N/A`, not as a smaller number. ADR-015.

**Why Silver keeps a daily snapshot of the entity tables.** `core_accounts`, `card_master` and
`ins_policies` are written with `replace_day` on `[as_of_date, <entity key>]`, so Gold for any
past date can be rebuilt from Silver. This reverses ADR-023, which kept only the current state
and paid for it with four named exceptions and a Silver↔Gold loop that interleaved one date at a
time; `NotReproducible`, `GoldGap` and the interleaving are gone. `OutOfOrder` and
`CorrectionNeedsReplay` remain, because Silver still has three tables that cannot be written in
the past: `core_customers` (SCD2) and `ref_branches` / `ref_products` (MERGE on a dateless key).
ADR-026 records the reversal; ADR-023 records what it cost. Reading a dated snapshot table takes
a date: `= D` for the facts, latest `<= D` for the SCD1 dimensions (`gold.snapshot_as_of`).

## 5. Banking rules

**Debt classification and NPL.** Circular 11/2021/TT-NHNN: days past due < 10 → group 1, 10–89 →
2, 90–179 → 3, 180–359 → 4, ≥ 360 → 5; NPL = groups 3–5. Silver recomputes the group from DPD
rather than trusting the source's own column, and raises a `WARN` when the two disagree, so the
disagreement is visible without blocking the date (`transforms/banking.py`).

**Card overdue ratios.** DPD 30+ and NPL 90+ are balance-weighted: the outstanding balance of
cards at or above the threshold over the total outstanding balance of active cards — not a count
of cards, which would understate exposure.

## 6. Governance

**Grants.** Per catalog / schema / table, by group: engineers write, analysts read Silver and the
serving views, branch users read only branch-filtered serving views. `SELECT` is granted **per
table**, and read-only groups get only `USE SCHEMA` on the schema, so a new Gold or ops table is
not exposed by default — it has to be added to `TABLE_GRANTS` deliberately. Each environment is
its own catalog. ADR-008.

**Masking and row filtering.** Column masks are SQL functions in `ops` that depend on the caller's
group (keep the last 3–4 digits, the first letter of each name word, the year of birth only, hide
income); the branch row filter is driven by `ops.user_branch`. Both stay on the base tables, so
they still apply when read through a view. The pipeline identity must be in `bank_admins` or
`data_engineers`, and Silver/Gold refuse to run otherwise — a masked read would make SCD2 hash
masked values and Gold aggregate row-filtered tables.

**Why readers never query `gold` directly.** The raw Gold tables hold rows of the batch being
written and of batches not yet cleaned up. Only the `gold_serving` views filter to the activated
batch. ADR-012.

**Lineage** is recorded by Unity Catalog itself for every read/write through Spark or SQL; this
repo adds the business-level lineage (which Silver table feeds which Gold table) in
[data_dictionary.md](data_dictionary.md), and a test fails if code creates a table that the
dictionary does not describe.

**Retention, erasure and PII access audit** are designed but not implemented, and the gap is
stated rather than hidden: ADR-025 and the runbook section "Lưu trữ & xoá dữ liệu khách hàng".

## 7. CI/CD

**Asset Bundles.** Jobs, notebooks, dashboards and variables are described in YAML; one codebase
targets dev / test / prod, differing only in variables (catalog, alert address, `run_as`,
expected-date lag, time zone). No hard-coded catalog or path anywhere in the code. ADR-004.

**The pipeline.** CI on every PR: a gitleaks scan over the full git history, ruff lint and format
check, unit tests and integration tests on local Spark + Delta, and a Vega-Lite compile of every
custom visualisation. CD on `main`: deploy to `test`, then run the daily job there as a smoke test
with `as_of_date=latest` and `require_progress=true` — it reprocesses the newest date through both
gates and the Gold publish, and fails if it processed nothing, so a green run can never mean
"there was nothing to do". Then a GitHub environment with required reviewers gates `prod`.
Authentication is GitHub OIDC federation only; a missing OIDC setting fails the job instead of
skipping it. ADR-009.

**Rollback.** Every successful prod deploy is tagged `prod-YYYYMMDD-HHMM-<sha7>`; a manual,
approval-gated workflow redeploys a chosen tag. It rolls back code only — data is handled by the
incident runbook — and it is unsafe after a release that dropped or retyped a column, where the
answer is to fix forward. ADR-022.

**How this maps to a bank's change process.** A branch is a personal dev environment, a PR is the
change request, CI is automated QA, the prod environment approval is the CAB sign-off, and the
Databricks job schedule is what Control-M would run.

## 8. Performance and cost

**Liquid clustering instead of partitioning.** Per-date volumes are thousands to ~100k rows, so
date partitions would produce many tiny files. `CLUSTER BY` on the columns actually filtered and
joined (`as_of_date`, `branchnbr`, account / customer id), `OPTIMIZE` and `VACUUM` weekly.
Branch-filtered tables cluster on `branchnbr` so the row filter can skip files. ADR-010.

**What actually costs time.** Measured per business date, the cost is dominated by the number of
Spark jobs and Delta commits, not by data volume — a two-row table still takes seconds. The
refactor that cut 27% per date did it by writing the DQ outputs once per date instead of once per
table and by removing metadata round trips, not by touching the transforms.
[benchmark_etl.md](benchmark_etl.md), ADR-020.

**Cost controls.** Serverless jobs with `availableNow`, so there is no idle compute; a `skip_gate`
first task so the four extra morning runs that exist only to wait for files stop immediately once
the expected date is published (ADR-021); only prod on a schedule; weekly `OPTIMIZE` / `VACUUM`;
at most two Gold batches kept per republished date.

**What is not known.** Nothing larger than ~20k customers / ~150k transactions per date has been
run, so this repo makes no claim about how the cost curve behaves at a larger volume. The
[README status table](../README.md#status-honest) marks measured numbers as measured and everything
else as code-only.

## 9. Machine learning

**The problem.** Retail customers with no in-force insurance policy, ranked by propensity to buy.

**Point-in-time correctness.** Features use only data at or before `as_of_date`, including the
customer's SCD2 version valid that day, and never read the insurance tables. The default label
(`holder`: already holds an in-force policy) trains a look-alike model, which is what a short
history supports; `label_mode="future"` (bought within `horizon_days` after `as_of`, existing
holders removed from the candidate set) is implemented for when the history is long enough.
ADR-011.

**Evaluation.** ROC-AUC, PR-AUC (the classes are very imbalanced, so ROC alone flatters the model)
and lift in the top decile, which is the number a campaign is actually run on. Tracked in MLflow,
registered in Unity Catalog. The job refuses to train if the newest Gold batch is older than
`max_gold_age_days`.

## 10. Failure scenarios

**30% of today's source file is wrong.** The DQ gate stops the date before anything is written to
Silver, the job fails, the alert email goes out, and the dashboards keep showing yesterday's
published batch — which is the point of the activation pointer. The source corrects the file; the
date is re-run.

**The source adds a column.** Auto Loader rescues it into `_rescued_data`, the `critical` schema
drift rule fails the date deliberately, and the column is added to the Silver config (as
`optional` so older files that lack it still pass).

**Data arrives three days late.** Silver processes dates in order, oldest first, and stops at the
first date whose files are missing rather than skipping it — so the watermark never moves past a
gap. `core_customers` (SCD2) and the two reference dimensions (MERGE) require that order
(ADR-026). Gold then builds every date Silver has finished and Gold still owes, in date order,
including a date in the middle of already-published ones.

**A corrected file for a date already published.** The next run that has work handles corrections
first: it re-runs Silver for that date and then rebuilds Gold as a new batch. Within
`correction_window_days` of the Silver watermark this is automatic; older than that it is an
operator-driven replay, because SCD2 and the reference dimensions cannot be written in the past
(ADR-026).

**The publish fails halfway.** Before activation: the tables written so far are restored to the
version captured in `ops.publish_versions`, so the failed batch leaves nothing behind. After
activation: no rollback — the pointer already targets the new batch and restoring would leave the
views pointing at deleted rows — and the run is marked FAILED for a human to look at. The decision
also checks the job still holds the writer lease, because restoring after losing it could delete
another job's writes. ADR-012, incident runbook section 5.

# Banking Lakehouse on Databricks

[![CI](https://github.com/lyntt28/banking-lakehouse-databricks/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lyntt28/banking-lakehouse-databricks/actions/workflows/ci.yml)

End-to-end lakehouse for a retail bank, built to look and run like a real bank's reporting
platform. Daily core-banking files (customers, deposits, loans, transactions, credit cards,
insurance) flow through **Bronze → Silver → Gold** on Databricks into two consumers:

- **3 business AI/BI dashboards**: **Card Business**, **Card Overdue Tracking** (from the
  credit-card overdue report) and **Retail Deposit**, plus a 4th **Operations Monitor**
  dashboard for the pipeline itself. They are generated from Python (no hand-edited JSON) with a shared
  visual style: KPI cards with day / month / year comparisons, gradient bar and combo
  charts, donuts and a hierarchical product table.
- An **ML feature table** and an insurance cross-sell model (MLflow).

Every date is quality-gated (DQ rules + quarantine), reconciled against the source system's
own summary reports, and published atomically, so a dashboard never shows a half-built day.
All data is synthetic.

> 🚧 Work in progress — see [Roadmap](#roadmap). The daily job (8 tasks) processes a new business date end-to-end on Databricks in 15.4 min measured; `bank_dev` holds 53 dates: see [Run on Databricks](#run-on-databricks-free-edition-serverless).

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

![Daily job DAG on Databricks](docs/images/databricks_job_dag.png)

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
Silver table check is 3.8–8.6 s. Step by step in [docs/benchmark_etl.md](docs/benchmark_etl.md).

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
| Dashboards (SQL warehouse) | on view | ~250–300 ms per dataset warm — **measured 2026-11-28 on a build that no longer exists** (42 dates, `scale=1.0`), not re-measured since ([benchmark](docs/benchmark.md)) |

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

## Dashboards

Four AI/BI dashboards are generated as code (`src/lakehouse/bi/lakeview/`) and deployed by the
bundle: **Card Business**, **Card Overdue Tracking**, **Retail Deposit** and the
**Operations Monitor**. Screenshots will be re-added after the `bank_dev` data is regenerated
with the current (neutral) product names.

## Architecture

### End-to-end flow

```mermaid
flowchart LR
    subgraph SRC["Source (simulated core banking)"]
        GEN["data_generator<br/>15 daily feeds, ~0.5-2% injected errors"]
        DET["Detail files<br/>customers, accounts, loans (loan balance),<br/>transactions, cards, card_transactions,<br/>card_statements, insurance, fx, targets"]
        SUM["Summary files<br/>card_kpi, deposit summary,<br/>card overdue report"]
        GEN --> DET & SUM
    end
    VOL[("UC Volume landing<br/>/raw_files/&lt;table&gt;/as_of_date=YYYY-MM-DD")]
    DET & SUM --> VOL

    subgraph BRZ["Bronze"]
        AL["Auto Loader<br/>all columns string, append-only<br/>+ _source_file, _as_of_date, _load_ts"]
    end
    VOL --> AL

    subgraph DAILY["silver_gold task: one business date at a time"]
        direction TB
        PEND["pending_dates()<br/>watermark ops.pipeline_runs,<br/>month-end history then daily,<br/>SLA / missing-file check"]
        SLV["Silver<br/>typing + standardising, dedup,<br/>DQ rules FAIL/WARN,<br/>MERGE / SCD2 dim_customer"]
        DQ{"DQ gate<br/>FAIL rate &lt; 5%?<br/>bronze = silver + quarantine<br/>+ exact dupes + superseded"}
        QUAR[("ops.dq_quarantine<br/>+ reasons")]
        GST["Gold staging (new batch_id)<br/>dims, facts, marts:<br/>loan overdue / NPL, deposit,<br/>card KPI daily / monthly, customer_360"]
        REC{"Reconciliation gate<br/>Gold = card_kpi / deposit_summary /<br/>overdue file"}
        PUB["Atomic publish<br/>ops.published_batches pointer<br/>(rollback before activation)"]
        PEND --> SLV --> DQ
        DQ -- FAIL rows --> QUAR
        DQ -- pass --> GST --> REC
        REC -- pass --> PUB
    end
    AL --> PEND
    DQ -- "over threshold" --> STOP(["Job FAILED + alert"])
    REC -- mismatch --> STOP

    subgraph SERVE["Serving"]
        VIEWS["gold_serving views<br/>+ reporting calendars<br/>(1 view per visual)"]
        GOV["Governance<br/>grants, PII masks, branch row filter"]
        DASH["3 AI/BI dashboards<br/>Card, Card Overdue, Retail Deposit<br/>+ Operations Monitor<br/>(generated as code, Vega-Lite custom viz)"]
        ML["ML feature table + MLflow<br/>insurance cross-sell"]
    end
    PUB --> VIEWS --> DASH
    VIEWS --> GOV
    PUB --> ML
```

### Daily job on Databricks

```mermaid
flowchart LR
    S[setup<br/>catalog, schemas,<br/>volume, ops tables] --> B[bronze<br/>Auto Loader, 15 sources]
    B --> SG[silver_gold<br/>per date: Silver, DQ gate,<br/>Gold staging, recon gate, publish]
    SG --> V[dashboard_views]
    V --> G[governance]
    G --> TD[table_docs<br/>UC table / column comments]
    W1([weekly: OPTIMIZE / VACUUM]) -.-> SG
    W2([weekly: ML cross-sell]) -.-> SG
    M([monitor job: Gold freshness, DQ spikes]) -.-> SG
```

### Control plane: what makes a day correct

The medallion layers are the easy part. Most of the engineering here is in the rules that decide
**whether a business date may be published at all**, and what happens when it may not
(`src/lakehouse/control/`, `src/lakehouse/pipelines/`).

| Mechanism | Problem it solves | Where |
|---|---|---|
| **Two gates before any publish** | The DQ gate stops the date before `silver` is touched; the reconciliation gate recomputes each KPI and compares it with the source system's own summary file, per metric **and per branch** (a total can match while two branches are wrong by opposite amounts). A mismatch means the Gold tables a dashboard reads are never written. | `pipelines/silver.py` `gate`, `pipelines/gold_steps.py` `run_gate` (ADR-002, ADR-007) |
| **Atomic publish by batch** | Overwriting 23 Gold tables one by one lets a dashboard see a half-built day. Instead every row carries a `batch_id`, publish only *appends*, and activation is one Delta commit into `ops.published_batches`. Readers query `gold_serving` views that pick the activated batch **present in the table snapshot being read**, because Delta does not snapshot two tables at the same instant. | `control/serving.py` (ADR-012) |
| **One writer at a time** | `max_concurrent_runs: 1` only covers one job. The daily job, backfill, weekly maintenance and manual notebook runs all take the same lease in `ops.writer_lock`, with a TTL so a crashed job releases it, and a fencing check (`ensure_held`) immediately before the commits that change what readers see. | `control/lock.py` (ADR-012) |
| **Rollback that knows when not to** | A publish that fails *before* activation is undone with `RESTORE` to the version captured in `ops.publish_versions`. After activation it is **not** undone — the pointer already targets the new batch. It also refuses to restore if the writer lease was lost, because another job may have written since. | `control/rollback.py` |
| **Replay semantics, written down** | Retry, re-run, late file, corrected file and backfill each have defined behaviour and a named exception when the job must stop (`OutOfOrder`, `GoldGap`, `CorrectionNeedsReplay`, `NotReproducible`) rather than silently diverging. They all exist to protect one storage decision — ADR-023 says which. | `pipelines/daily.py`, `docs/runbook.md` |
| **Independent watchdog** | If the daily job never starts, no task inside it can complain. A separate job checks Gold freshness and compares each DQ rule's failure rate against the median of its own history, so a rule drifting from 0.5% to 4% is caught even though it never trips the 5% gate. | `control/monitor.py` |

Why this is hand-written instead of Lakeflow Declarative Pipelines (DLT): **ADR-024**.

### Dashboards as code

```mermaid
flowchart LR
    PY["src/lakehouse/bi/lakeview/<br/>core.py (Dash, glossy_style, theme)<br/>vega.py (KPI cards, bars, combo, donut, table)<br/>card.py / overdue.py / deposit.py"]
    GEN2["PYTHONPATH=src python -m lakehouse.bi.lakeview"]
    OUT["dashboards/*.lvdash.json<br/>dashboards/custom_viz/**"]
    CI["CI: ruff, pytest (files up to date,<br/>field checks), Vega-Lite compile"]
    WS["Databricks Lakeview<br/>bundle deploy (dev / test / prod)"]
    PY --> GEN2 --> OUT --> CI --> WS
```

Environments: `bank_dev` | `bank_test` | `bank_prod` (one Unity Catalog catalog each).
Deployment: Declarative Automation Bundles + GitHub Actions (CI on every PR, CD main → test → approval → prod).

## Key features

Correctness first (details in [Control plane](#control-plane-what-makes-a-day-correct)):
- **Two gates before publish** — FAIL/WARN DQ rules with per-rule stop thresholds (key rules and
  schema drift: 0%, others 5%), quarantine with failure reasons, row-count reconciliation
  (`bronze = silver + quarantine + exact duplicates + rows of superseded files`), then Gold KPIs
  recomputed from detail rows and compared against the source system's own summary files.
- **Atomic Gold publish** — batch ids plus a one-commit activation pointer, so a dashboard never
  shows a half-built day; `RESTORE`-based rollback before activation only.
- **One writer at a time** — a leased lock in `ops.writer_lock` shared by every writing job, with
  TTL expiry and a fencing check before the commits readers can see.
- **Defined replay semantics** — retry / re-run / late file / correction / backfill each behave a
  defined way, and the job stops with a named exception rather than diverging.
- **Observable** — `ops.pipeline_runs`, `ops.task_runs` (per step, rows in/out, duration),
  `ops.file_manifest`, `ops.dq_results`, JSON driver logs, and an Operations Monitor dashboard.

Data and modelling:
- **Realistic fake data** — layouts mimic real Vietnamese core-banking extracts; ~0.5–2%
  injected errors (duplicate/null keys, bad dates, negative balances, orphan foreign keys,
  invalid debt groups). No real customer data. See [data_generator](data_generator/README.md).
- **Banking rules** — debt classification (groups 1–5) by days past due per Circular
  11/2021/TT-NHNN, NPL = groups 3–5.
- **Star schema with conformed dimensions** — marts read facts, never Silver, so every mart
  shares one grain, key and definition ([star_schema.md](docs/star_schema.md)).
- **SCD Type 2** — customer history with a single idempotent MERGE.
- **Idempotent ingestion** — Auto Loader checkpoints: re-running reads only new files.
- **CI/CD** — gitleaks + ruff + pytest on every PR; bundle validation; dev → test → prod deploy
  with OIDC only, release tags and an approval-gated rollback workflow.

## CI/CD
- **CI** (`.github/workflows/ci.yml`, every PR): gitleaks secret scan over the full git history,
  ruff lint + `ruff format --check`, unit + integration pytest on local Spark, Vega-Lite compile; `bundle validate` only once
  `CD_ENABLED=true` (shows as skipped before).
- **Monitoring**: job `banking_monitor_daily`, independent of the daily job, fails (→ email) when
  Gold is stale or a DQ rule's failure rate spikes against its own history (`docs/runbook.md`).
- **CD** (`.github/workflows/cd.yml`, push to `main`): tests → deploy bundle to `test` and run the daily job there (DQ gate and reconciliation failures stop the pipeline) → wait for approval → deploy to `prod`. Only `prod` has a schedule (06:30 Asia/Ho_Chi_Minh).
- One-time setup in GitHub → Settings → Environments: create `ci`, `test` and `prod`; add secrets `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` (deploy service principal, **OIDC only**, federation policy for `repo:<owner>/<repo>:environment:<env>`) and, for `test`/`prod`, `DATABRICKS_RUN_AS_SP` (separate runtime service principal used as `run_as`) and `ALERT_EMAIL` (job failure alerts; missing → CD fails instead of deploying with the placeholder address); add *Required reviewers* to `prod`. Then set repo variable `CD_ENABLED=true`.
- **Releases & rollback**: each prod deploy is tagged `prod-YYYYMMDD-HHMM-<sha7>`; the manual
  workflow **Rollback prod** (`.github/workflows/rollback.yml`, needs prod approval) redeploys a
  chosen tag. Code only; data fixes follow `docs/incident_runbook.md` (ADR-022, runbook "Rollback deploy").
- `CD_ENABLED` unset → deploy jobs show as **skipped** (demo mode, nothing deployed). Set → missing config **fails** the run; prod only deploys after the smoke test on `test` succeeded.
- Batch control, the Gold reconciliation gate and rerun/correction/backfill semantics: see `docs/runbook.md`; incidents: `docs/incident_runbook.md`; grain & lineage: `docs/data_dictionary.md`; coding standards: `CONTRIBUTING.md`.
- Tests: `pytest -m "not integration" --cov` (unit) and `pytest -m integration` (Bronze → Silver → Gold end-to-end on local Delta with failure scenarios: missing/late/duplicate files, reruns, reconciliation failure, out-of-order runs).

## Conventions
English for everything an outside reader meets first — this README, `docs/`, the bundle
(`databricks.yml`, `resources/`) and the GitHub workflows. Vietnamese comments appear inside the
Python only where they explain Vietnamese banking rules (Circular 11/2021, source-file grain,
correction semantics); all identifiers are English. Full rules: [CONTRIBUTING.md](CONTRIBUTING.md).

## Repository layout
```
databricks.yml          Bundle: variables + targets dev / test / prod
resources/jobs.yml      Job banking_lakehouse_daily (tasks + retries)
data_generator/         Fake core-banking data (15 source feeds, see `src/lakehouse/transforms/bronze.py`) with injected errors
src/00_setup/           Catalog, schemas, volume, ops tables; sample data; governance; maintenance; backfill
src/01_bronze/ ... 04_ml/  Thin notebooks: read widgets, call lakehouse.pipelines.*.run()
src/lakehouse/          Python package, layered (lower layers never import upper ones, tested):
  pipelines/              orchestration: daily, silver (one function per step), gold + gold_steps
  bi/  admin/             dashboard views + Lakeview generator; governance, Delta maintenance
  control/                batch control: calendar, runs (ops.*), lock, rollback, serving, gold_tables
  transforms/             pure Spark business logic: bronze, silver, dq, banking, gold*, ml_features
  contract.py             data contract with the source system
  common/                 infra without business logic: names, dates, delta_io, ops_log, scd2
tests/                  pytest unit tests (local Spark), tests/integration (end-to-end + failures)
docs/decisions.md       Architecture decision records (ADR-001..025)
docs/design_rationale.md Why the pipeline is built this way, answer by answer, linked to code
docs/star_schema.md     Gold star schema: dims, facts, grain, keys
docs/gold_dashboards.md Gold BI overview, links to the per-dashboard specs:
docs/overdue_dashboard.md, docs/deposit_dashboard.md, docs/card_dashboard.md
                        business rules, metric definitions, date logic, migration
docs/custom_visualizations.md  Vega-Lite custom viz (Public Preview) and how to apply
dashboards/custom_viz/  Generated Vega-Lite specs + field mapping
tools/                  benchmark_dashboards.py (SQL Warehouse benchmark), compile_vega_specs.js
```

## Run it
```bash
# local tests
# requires Python 3.11 (see .python-version) and Java 17
pip install -r requirements-dev.txt
ruff check . && ruff format --check . && pytest -q

# fake data locally (10% volume)
python -m data_generator.generate --out ./data/landing --days 3 --scale 0.1

# deploy to Databricks
databricks auth login --host <workspace-url>
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run banking_lakehouse_daily -t dev
# test / prod are deployed by CD (alert email from the ALERT_EMAIL secret); by hand:
databricks bundle deploy -t prod --var notification_email=you@example.com
```

## Status (honest)
| Area | Status |
|---|---|
| Daily pipeline Bronze → Silver → Gold (DQ gate, recon, atomic publish) | **Running** on Databricks Free Edition (dev), on a deployed bundle that is not `main` (see [Run on Databricks](#run-on-databricks-free-edition-serverless)). Rebuilt from scratch on 2026-12-05 at generator `scale=0.3`: **53 business dates (2025-01-31 → 2026-12-01)**, 22 month-end + 31 daily, all through both gates and the atomic publish |
| Daily job on one new business date (all 8 tasks) | **Measured** 2026-12-05: 15.4 min end to end, every task green, on 2026-12-01 ([ETL benchmark](docs/benchmark_etl.md)). `table_docs` was a first-run-after-rebuild; steady state would be ≈ 11.5 min |
| 4 AI/BI dashboards (Card, Card Overdue, Deposit, Operations Monitor) | **Running** on the dev workspace, deployed by the bundle |
| Dashboard query cost | **Measured 2026-11-28 on the previous build** (42 dates, `scale=1.0`) — warm runs ~250–300 ms per dataset ([benchmark](docs/benchmark.md)). **Not re-measured** after the 2026-12-04 rebuild. SQL only: before / after query sets differ (31 vs 34 datasets) and browser page load was not measured |
| CI (ruff, pytest, Vega-Lite compile) | **Running** on GitHub Actions; `bundle validate` skipped until `CD_ENABLED=true` |
| CD test → approval → prod, release tags, Rollback prod workflow | Code only — not yet run against a workspace |
| `skip_gate` (skip scheduled runs with nothing to do) | Code + unit test. The task **runs** on Databricks (13–16 s) but has never taken its skip branch: it only computes an expected date when `expected_lag_days` is set, and dev leaves it unset, so `has_work` is always `true` |
| Unity Catalog governance (grants, masks, row filters) | Dry-run only (Free Edition limits); the `governance` task ran 2026-12-05 in 13 s as part of the measured daily run |
| Table / column comments (from the data dictionary) | **Running**: counted 2026-12-05 after the rebuild, every table in `silver` (15), `gold` (45), `gold_serving` (26) and `ops` (11) on `bank_dev` has a comment, 0 missing; a test fails if code creates an undocumented table. Bronze is not covered by design. Not durable across a rebuild — `reset=true` drops the tables and their comments with them, and the next `table_docs` run costs 269 s instead of 38 s to write them all back |
| MLflow cross-sell model | **Ran** on dev on 2026-11-30, on a build that no longer exists (42 dates, `scale=1.0`): ROC AUC 0.76, PR AUC 0.24 at a 7.3% base rate, lift 3.7× in the top 10% (random split). **Not re-run** since; the data has been rebuilt twice at a different scale, so these numbers describe data that is gone. Out-of-time score needs feature snapshots ≥ 90 days old — not available yet |
| Monitoring job (Gold freshness, DQ spikes) | **Ran** on dev on 2026-11-30: failed as intended while Gold was 16 days old, passed once the daily runs caught up; not re-run since the 2026-12-04 rebuild; scheduled in prod only |
| Liquid clustering / OPTIMIZE | Code only — no before/after numbers yet |
| Parallel Silver checks + Gold publish | **Measured 2026-11-30 on a build that no longer exists**: ~12% less time per date than `parallel=false` (14 dates, no failures). **Not measured** on the current build, where every run used `parallel=false`, see [ETL benchmark](docs/benchmark_etl.md); still off by default |
| Retention, customer erasure, PII access audit | **Designed only** (ADR-025 + runbook): no code. Needs a workspace with real account groups and `VACUUM` |
| Azure ADLS + Terraform, Streaming AML | Planned |

**Known limit (3):** there is no procedure for rebuilding **Bronze** from scratch, and the
obvious move breaks. `05_backfill` with `reset=true` drops Silver and Gold but leaves the Bronze
tables and the Auto Loader checkpoints under `ops.checkpoints/bronze/` alone. Dropping the Bronze
tables by hand without clearing those checkpoints leaves the pipeline unable to rebuild: each
stream resumes from its checkpoint, finds no new file, and then fails writing to a sink table that
no longer exists (`TABLE_OR_VIEW_NOT_FOUND`). Observed on `bank_dev` on 2026-12-05. Regenerating
the landing files happens to work around it only because the new files have names Auto Loader has
not seen; identical filenames would not be re-read. Neither `docs/runbook.md` nor
`docs/incident_runbook.md` covers this.

**Known limit (2):** a past business date cannot be rebuilt without replaying from Bronze —
`silver.core_accounts`, `card_master` and `ins_policies` keep only the current state, which is
where `OutOfOrder` / `GoldGap` / `NotReproducible` and the Silver↔Gold interleaving come from.
Deliberate, with the alternative costed in **ADR-023**.

**Known limit (1):** atomic publish is atomic per table: a reader sees the whole old or the
whole new batch of each table. It is **not** multi-table ACID; a query that joins several
serving views while a batch is being activated may, in a narrow window, mix batches
(ADR-012, consequences).

## Roadmap
- [x] Project skeleton, bundle config, CI
- [x] Reusable DQ, SCD2 and debt-classification logic with unit tests
- [x] Fake data generator: core banking, cards, insurance, reconciliation summaries
- [x] Bronze ingestion (Auto Loader) — ✅ ran on Databricks
- [x] Silver: typing, DQ gate, MERGE, SCD2 — ✅ ran on Databricks (53 dates on the current `bank_dev`)
- [x] Gold BI star schema + marts (loan overdue / NPL with D-1·M-1·Y-1, deposit, customer 360), Silver↔Gold reconciliation — ✅ ran on Databricks
- [x] Gold card marts (daily, spend mix, monthly MoM/YoY + % target) and reconciliation with source summary files (card KPI, deposit_summary)
- [x] Deposit marts (trend D-1/M-1/Y-1, tenor, CASA customers, Study Saving new accounts) + 13-month history generation and backfill notebook
- [x] 3 business AI/BI dashboards (Card Business, Card Overdue Tracking, Retail Deposit) + Operations Monitor generated as code, opened on the dev workspace; redesigned with one shared style and palette (`Dash.glossy_style`, `vega.py`)
- [x] Gold ML feature table + insurance cross-sell propensity model (MLflow, UC registry, scored list) — ✅ ran on Databricks
- [x] CD: main → test (deploy + smoke test that must reprocess the latest day through both gates and Gold publish) → manual approval → prod, OIDC auth only (needs GitHub environments + secrets; optional `DATABRICKS_WAREHOUSE_ID` variable for non-Free-Edition workspaces) — not yet run against a workspace
- [x] Unity Catalog governance as code: RBAC grants (readers only see `gold_serving` views), PII column masks + tags, branch row filter (dry-run on Free Edition)
- [x] Atomic Gold publish: batch IDs + activation pointer (`ops.published_batches`), serving views, rollback only before activation, shared writer lock across jobs (ADR-012) — integration-tested on local Delta, ✅ ran on Databricks
- [x] Performance tuning code: liquid clustering, OPTIMIZE/VACUUM weekly job, before/after benchmark notebook (numbers pending a Databricks run)
- [x] Dashboard refactor (Overdue, Deposit, Card): reporting calendars, point-in-time date logic, stock vs flow + completeness flags, incremental monthly marts, Overdue Silver↔Gold recon, targets by customer type / growth targets (ADR-013..015)
- [x] Star schema for deposit and card (dim_card, 3 new facts; marts read facts) (ADR-016)
- [x] Vega-Lite specs for the original look (KPI cards, gauges, dual-axis, two-year stacks), compiled in CI and emitted as Custom Viz widgets by the generator (ADR-017)
- [x] Code organisation: layered `lakehouse` package with enforced import direction, Gold table registry + one function per step, Silver DQ outputs written once per day, measured post-activation steps (ADR-018..020) — ✅ ran on Databricks; the −27% per date was measured on the previous build and not reproduced on the current one ([ETL benchmark](docs/benchmark_etl.md))
- [x] Operating cost: skip empty scheduled runs (ADR-021), cost section; release tags + code rollback workflow (ADR-022); `ruff format --check` in CI
- [x] Decisions that were implicit written down: Silver state model and where the replay rules
      come from (ADR-023), why not Lakeflow Declarative Pipelines (ADR-024), retention / erasure /
      PII access audit design (ADR-025); bounded correction-detection window; date planning from
      every required feed, not only `loans`
- [ ] Implement ADR-025 (erasure job + `ops.erasure_log`) on a workspace with real UC groups
- [ ] Azure Databricks deployment (ADLS Gen2, Terraform, service principal)
- [ ] Streaming AML alerts

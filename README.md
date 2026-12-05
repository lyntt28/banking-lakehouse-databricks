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

> 🚧 Work in progress — see [Roadmap](#roadmap). Daily job runs end-to-end on Databricks: see [Run on Databricks](#run-on-databricks-free-edition-serverless).

## Run on Databricks (Free Edition, serverless)

`bank_dev` was rebuilt from scratch on 2026-11-30 with the current code: **40 business dates**
(12 month-end snapshots 2025-11-30 → 2026-10-31, then daily 2026-11-01 → 2026-11-28), in two
runs of the daily job, all 6 tasks green; two more normal daily runs then added 2026-11-29 and
2026-11-30 (**42 dates**). Every date passed the DQ gate, the reconciliation gate and the atomic
Gold publish.

![Daily job DAG on Databricks](docs/images/databricks_job_dag.png)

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
[docs/benchmark_etl.md](docs/benchmark_etl.md).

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
| Dashboards (SQL warehouse) | on view | ~250–300 ms per dataset, warm ([benchmark](docs/benchmark.md)) |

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
| Daily pipeline Bronze → Silver → Gold (DQ gate, recon, atomic publish) | **Running** on Databricks Free Edition (dev): `bundle deploy -t dev` + 5 `banking_lakehouse_daily` runs from post-#52 code on 2026-12-05 00:31–01:02 UTC, all 8 tasks green on the runs with nothing pending ([evidence](docs/verify_pr52.md)). The `bank_dev` row counts / date range are **not** stated here: the catalog is being regenerated as this is written |
| 4 AI/BI dashboards (Card, Card Overdue, Deposit, Operations Monitor) | **Running** on the dev workspace, deployed by the bundle |
| Dashboard query cost | **Measured** — warm runs ~250–300 ms per dataset ([benchmark](docs/benchmark.md)). SQL only: before / after query sets differ (31 vs 34 datasets) and browser page load was not measured |
| CI (ruff, pytest, Vega-Lite compile) | **Running** on GitHub Actions; `bundle validate` skipped until `CD_ENABLED=true` |
| CD test → approval → prod, release tags, Rollback prod workflow | Code only — not yet run against a workspace |
| `skip_gate` (skip scheduled runs with nothing to do) | **Ran** on dev (2026-12-05, 4 runs): the task executes and publishes `has_work=true`, the job continues. The skip path itself was **not** exercised — dev has no `expected_lag_days`, so `skip_reason` always returns `None`. Needs a target with an expected date (test / prod) |
| Unity Catalog governance (grants, masks, row filters) | Dry-run only (Free Edition limits) |
| Table / column comments (from the data dictionary) | **Running**: every Silver, Gold, serving view and ops table on `bank_dev` has a comment; a test fails if code creates an undocumented table |
| MLflow cross-sell model | **Ran** on dev (2026-11-30): ROC AUC 0.76, PR AUC 0.24 at a 7.3% base rate, lift 3.7× in the top 10% (random split). Out-of-time score needs feature snapshots ≥ 90 days old — not available yet |
| Monitoring job (Gold freshness, DQ spikes) | **Ran** on dev: failed as intended while Gold was 16 days old, passed once the daily runs caught up; scheduled in prod only |
| Liquid clustering / OPTIMIZE | Code only — no before/after numbers yet |
| Parallel Silver checks + Gold publish | **Measured** on dev: ~12% less time per date than `parallel=false` (14 dates, no failures), see [ETL benchmark](docs/benchmark_etl.md); still off by default |
| Date spine from every required Bronze feed (`silver.bronze_dates`, PR #52) | **Proven** on dev (2026-12-05): a landing date with all 11 other required feeds but no `loans` file entered the plan and stopped at `SourceFilesMissing: ['loan_snapshots']` — `ops.pipeline_runs` records it FAILED, the watermark did not advance. The pre-#52 loans-only spine plans `[]` for the same state, i.e. would have skipped the date. Costs ~+3 s per run vs reading `loans` alone ([evidence](docs/verify_pr52.md)) |
| `bronze_dates` union portable on Spark Connect (`common.frames.union_all`, PR #73) | **Found on dev and fixed**: `reduce(DataFrame.unionByName, …)` raised `JVM_ATTRIBUTE_NOT_SUPPORTED` on serverless `client.2.5` (pyspark 3.5.0) while working on `client.6.6`, the environment the job tasks get ([evidence](docs/verify_pr52.md)). Fixed on `main` in PR #73 with a guard against the pattern; the fix itself has **not** been re-run on Databricks |
| Bounded correction scan (`correction_window_days`, ADR-023, PR #52) | **Ran** on dev (2026-12-05) and **no saving was measurable**: `find_corrections` takes ~2.9 s median whether the window is 35 days, 0 days or the whole 52-date history (6 reps each, overlapping ranges); whole-job `silver_gold` with nothing pending was 22 s both bounded and unbounded. Planning is not recorded in `ops.task_runs` at all, so the "planning step got faster" claim is **not measurable** from that table. The growth-with-history the ADR argues against is unverified at this size, not disproved ([evidence](docs/verify_pr52.md)) |
| Retention, customer erasure, PII access audit | **Designed only** (ADR-025 + runbook): no code. Needs a workspace with real account groups and `VACUUM` |
| Azure ADLS + Terraform, Streaming AML | Planned |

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
- [x] Silver: typing, DQ gate, MERGE, SCD2 — ✅ ran on Databricks (40 dates)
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
- [x] Code organisation: layered `lakehouse` package with enforced import direction, Gold table registry + one function per step, Silver DQ outputs written once per day, measured post-activation steps (ADR-018..020) — ✅ ran on Databricks, −27% per date ([ETL benchmark](docs/benchmark_etl.md))
- [x] Operating cost: skip empty scheduled runs (ADR-021), cost section; release tags + code rollback workflow (ADR-022); `ruff format --check` in CI
- [x] Decisions that were implicit written down: Silver state model and where the replay rules
      come from (ADR-023), why not Lakeflow Declarative Pipelines (ADR-024), retention / erasure /
      PII access audit design (ADR-025); bounded correction-detection window; date planning from
      every required feed, not only `loans` — ✅ both ran on Databricks: the wider date spine is
      proven, the bounded window showed no measurable saving ([verify_pr52.md](docs/verify_pr52.md))
- [ ] Implement ADR-025 (erasure job + `ops.erasure_log`) on a workspace with real UC groups
- [ ] Azure Databricks deployment (ADLS Gen2, Terraform, service principal)
- [ ] Streaming AML alerts

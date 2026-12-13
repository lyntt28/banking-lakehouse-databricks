# Architecture

Moved from the README: the full data flow, the daily job, the control plane that decides whether a business date may be published, dashboards as code, the feature list, conventions and the repository layout.

## Overview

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
  invalid debt groups). No real customer data. See [data_generator](../data_generator/README.md).
- **Banking rules** — debt classification (groups 1–5) by days past due per Circular
  11/2021/TT-NHNN, NPL = groups 3–5.
- **Star schema with conformed dimensions** — marts read facts, never Silver, so every mart
  shares one grain, key and definition ([star_schema.md](star_schema.md)).
- **SCD Type 2** — customer history with a single idempotent MERGE.
- **Idempotent ingestion** — Auto Loader checkpoints: re-running reads only new files.
- **CI/CD** — gitleaks + ruff + pytest on every PR; bundle validation; dev → test → prod deploy
  with OIDC only, release tags and an approval-gated rollback workflow.

## Conventions
English for everything an outside reader meets first — the README, `docs/`, the bundle
(`databricks.yml`, `resources/`) and the GitHub workflows. Vietnamese comments appear inside the
Python only where they explain Vietnamese banking rules (Circular 11/2021, source-file grain,
correction semantics); all identifiers are English. Full rules: [CONTRIBUTING.md](../CONTRIBUTING.md).

## Repository layout
```
databricks.yml          Bundle: variables + targets dev / test / prod
resources/jobs.yml      Job banking_lakehouse_daily (tasks + retries)
data_generator/         Fake core-banking data (15 source feeds, see `src/lakehouse/transforms/bronze.py`) with injected errors
src/00_setup/           Catalog, schemas, volume, ops tables; sample data; governance; maintenance; backfill
src/01_bronze/ ... 04_ml/  Thin notebooks: read widgets, call lakehouse.pipelines.*.run()
src/05_orchestration/    Daily job notebook: Silver then Gold for each business date
src/lakehouse/          Python package, layered (lower layers never import upper ones, tested):
  pipelines/              orchestration: daily, silver (one function per step), gold + gold_steps
  bi/  admin/             dashboard views + Lakeview generator; governance, Delta maintenance
  control/                batch control: calendar, runs (ops.*), lock, rollback, serving, gold_tables
  transforms/             pure Spark business logic: bronze, silver, dq, banking, gold*, ml_features
  contract.py             data contract with the source system
  common/                 infra without business logic: names, dates, delta_io, ops_log, scd2
tests/                  pytest unit tests (local Spark), tests/integration (end-to-end + failures)
docs/architecture.md    This file: data flow, control plane, features, layout
docs/status.md          What runs, what is measured, dry-run or code only; known limits; roadmap
docs/run_history_and_cost.md  Runs on Databricks with task timings; operating cost
docs/cicd.md            CI, CD, releases and rollback; how to run tests and deploy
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


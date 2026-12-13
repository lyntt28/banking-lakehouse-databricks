# Banking Lakehouse on Databricks

[![CI](https://github.com/lyntt28/banking-lakehouse-databricks/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lyntt28/banking-lakehouse-databricks/actions/workflows/ci.yml)

A daily reporting platform for a retail bank, built on Databricks the way a bank's data
warehouse team would run it. All data is synthetic.

## The problem

A bank receives files from its core system every day: customers, deposits, loans,
transactions, credit cards and insurance. Management dashboards must show the right numbers
for each business date. A late file, a duplicate file or a half-finished load must never put
wrong figures in front of a reader.

This project loads **15 daily source feeds** through **Bronze → Silver → Gold**, checks every
date before it is published, and serves **4 AI/BI dashboards** and an ML model.

## Architecture

```mermaid
flowchart LR
    SRC["15 daily feeds<br/>(synthetic core banking,<br/>~0.5-2% injected errors)"] --> BRZ["Bronze<br/>Auto Loader"]
    BRZ --> SLV["Silver<br/>typing, dedup, DQ rules,<br/>SCD2 customers"]
    SLV --> DQ{"DQ gate"}
    DQ -- fail --> STOP(["Job fails,<br/>nothing published"])
    DQ -- pass --> GLD["Gold<br/>star schema + marts<br/>(23 tables)"]
    GLD --> REC{"Reconciliation gate<br/>vs source summary files"}
    REC -- mismatch --> STOP
    REC -- pass --> PUB["Atomic publish<br/>(one batch pointer)"]
    PUB --> DASH["4 AI/BI dashboards"]
    PUB --> ML["ML feature table<br/>+ MLflow model"]
```

Runs as one Databricks job (setup → bronze → silver_gold → dashboard_views → governance →
table_docs), deployed with Declarative Automation Bundles to `bank_dev` / `bank_test` /
`bank_prod`. Full diagrams and the control plane: [docs/architecture.md](docs/architecture.md).

## Highlights

- **Two gates before publish.** DQ rules with quarantine and stop thresholds, then Gold KPIs
  recomputed and compared with the source system's own summary files, per metric and per branch.
- **Atomic publish.** A dashboard never shows a half-built day: Gold rows carry a `batch_id`
  and one Delta commit activates the batch. Rollback works before activation.
- **One writer at a time.** A leased lock shared by the daily job, backfill and maintenance.
- **Defined replay rules.** Retry, re-run, late file, corrected file and backfill each behave a
  set way, or stop with a named error instead of silently diverging.
- **Banking logic.** Debt groups 1–5 by days past due (Circular 11/2021/TT-NHNN), NPL,
  SCD Type 2 customer history, Kimball star schema with conformed dimensions.
- **Dashboards as code.** Card Business, Card Overdue Tracking, Retail Deposit and an
  Operations Monitor, generated from Python and deployed by the bundle.
- **Tested.** Unit tests and end-to-end integration tests with failure scenarios (missing,
  late and duplicate files, reruns, reconciliation failure) on local Spark + Delta.

## Results

| What | Result |
|---|---|
| Daily pipeline on Databricks Free Edition (dev) | 53 business dates (2025-01-31 → 2026-12-01) after a rebuild on 2026-12-05 at generator `scale=0.3`; every date passed the DQ gate, reconciliation and publish |
| Daily job, one new business date | 15.4 min end to end, all 8 tasks green (2026-12-05); silver_gold ~5.9 min per date across the 53-date backfill ([details](docs/run_history_and_cost.md)) |
| Dashboard queries (SQL warehouse, warm) | ~250–300 ms per dataset, measured 2026-11-28 on the previous build, not re-measured ([benchmark](docs/benchmark.md)) |
| Missing-file test on dev | A date without the loans file failed as intended; the watermark did not move ([evidence](docs/verify_pr52.md)) |
| Insurance cross-sell model (MLflow) | ROC AUC 0.76, lift 3.7× in the top 10%, on the 2026-11-30 build (not re-run since) |

Run history, task timings and operating cost: [docs/run_history_and_cost.md](docs/run_history_and_cost.md).

## Status

| Part | Status |
|---|---|
| Daily pipeline and 4 dashboards | **Running** on the dev workspace |
| Monitoring job, MLflow model | **Ran** on dev; monitoring is scheduled in prod only |
| CI: gitleaks, ruff, pytest, Vega-Lite compile | **Running** on every PR |
| CD: test → smoke test → approval → prod, release tags, rollback | **Code only.** `CD_ENABLED` is not set, so on each push to `main` the CD workflow runs the tests and then skips `deploy-test` and `deploy-prod`. A green CD run therefore does not mean anything was deployed |
| Unity Catalog governance (grants, PII masks, row filter) | **Dry-run only** (Free Edition limits) |
| Liquid clustering / OPTIMIZE benchmark | Code only, no numbers yet |
| Retention and customer erasure (ADR-025) | Designed only |
| Azure ADLS Gen2 + Terraform, streaming AML | Planned |

Full status with evidence, known limits and roadmap: [docs/status.md](docs/status.md).

## Screenshots

![Daily job DAG on Databricks](docs/images/databricks_job_dag.png)

Dashboard screenshots will be added after the `bank_dev` data is regenerated.

## Run it

```bash
# local tests (Python 3.11, Java 17)
pip install -r requirements-dev.txt
ruff check . && ruff format --check . && pytest -q

# fake data locally (10% volume)
python -m data_generator.generate --out ./data/landing --days 3 --scale 0.1

# deploy to a Databricks workspace
databricks auth login --host <workspace-url>
databricks bundle deploy -t dev
databricks bundle run banking_lakehouse_daily -t dev
```

CI/CD setup, releases and rollback: [docs/cicd.md](docs/cicd.md). Step-by-step first run:
[docs/runbook.md](docs/runbook.md).

## Documentation

| Topic | Document |
|---|---|
| Architecture, control plane, repository layout | [architecture.md](docs/architecture.md) |
| Why it is built this way | [design_rationale.md](docs/design_rationale.md), [decisions.md](docs/decisions.md) (ADR-001..025) |
| Gold star schema, data dictionary | [star_schema.md](docs/star_schema.md), [data_dictionary.md](docs/data_dictionary.md) |
| Dashboards | [gold_dashboards.md](docs/gold_dashboards.md) |
| Operations and incidents | [runbook.md](docs/runbook.md), [incident_runbook.md](docs/incident_runbook.md) |
| Fake data generator | [data_generator/README.md](data_generator/README.md) |
| Coding standards | [CONTRIBUTING.md](CONTRIBUTING.md) |

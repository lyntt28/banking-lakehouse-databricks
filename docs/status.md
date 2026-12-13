# Status, known limits and roadmap

Moved from the README. Each row says whether a part is running, measured, dry-run, code only or planned, with the evidence.

## Status (honest)
| Area | Status |
|---|---|
| Daily pipeline Bronze → Silver → Gold (DQ gate, recon, atomic publish) | **Running** on Databricks Free Edition (dev): `bundle deploy -t dev` + 5 `banking_lakehouse_daily` runs from post-#52 code on 2026-12-05 00:31–01:02 UTC, all 8 tasks green on the runs with nothing pending ([evidence](verify_pr52.md)). The `bank_dev` row counts / date range are **not** stated here: the catalog is being regenerated as this is written |
| 4 AI/BI dashboards (Card, Card Overdue, Deposit, Operations Monitor) | **Running** on the dev workspace, deployed by the bundle |
| Dashboard query cost | **Measured** — warm runs ~250–300 ms per dataset ([benchmark](benchmark.md)). SQL only: before / after query sets differ (31 vs 34 datasets) and browser page load was not measured |
| CI (ruff, pytest, Vega-Lite compile) | **Running** on GitHub Actions; `bundle validate` skipped until `CD_ENABLED=true` |
| CD test → approval → prod, release tags, Rollback prod workflow | Code only — not yet run against a workspace |
| `skip_gate` (skip scheduled runs with nothing to do) | **Ran** on dev (2026-12-05, 4 runs): the task executes and publishes `has_work=true`, the job continues. The skip path itself was **not** exercised — dev has no `expected_lag_days`, so `skip_reason` always returns `None`. Needs a target with an expected date (test / prod) |
| Unity Catalog governance (grants, masks, row filters) | Dry-run only (Free Edition limits) |
| Table / column comments (from the data dictionary) | **Running**: every Silver, Gold, serving view and ops table on `bank_dev` has a comment; a test fails if code creates an undocumented table |
| MLflow cross-sell model | **Ran** on dev (2026-11-30): ROC AUC 0.76, PR AUC 0.24 at a 7.3% base rate, lift 3.7× in the top 10% (random split). Out-of-time score needs feature snapshots ≥ 90 days old — not available yet |
| Monitoring job (Gold freshness, DQ spikes) | **Ran** on dev: failed as intended while Gold was 16 days old, passed once the daily runs caught up; scheduled in prod only |
| Liquid clustering / OPTIMIZE | Code only — no before/after numbers yet |
| Parallel Silver checks + Gold publish | **Measured** on dev: ~12% less time per date than `parallel=false` (14 dates, no failures), see [ETL benchmark](benchmark_etl.md); still off by default |
| Date spine from every required Bronze feed (`silver.bronze_dates`, PR #52) | **Proven** on dev (2026-12-05): a landing date with all 11 other required feeds but no `loans` file entered the plan and stopped at `SourceFilesMissing: ['loan_snapshots']` — `ops.pipeline_runs` records it FAILED, the watermark did not advance. The pre-#52 loans-only spine plans `[]` for the same state, i.e. would have skipped the date. Costs ~+3 s per run vs reading `loans` alone ([evidence](verify_pr52.md)) |
| `bronze_dates` union portable on Spark Connect (`common.frames.union_all`, PR #73) | **Found on dev and fixed**: `reduce(DataFrame.unionByName, …)` raised `JVM_ATTRIBUTE_NOT_SUPPORTED` on serverless `client.2.5` (pyspark 3.5.0) while working on `client.6.6`, the environment the job tasks get ([evidence](verify_pr52.md)). Fixed on `main` in PR #73 with a guard against the pattern; the fix itself has **not** been re-run on Databricks |
| Bounded correction scan (`correction_window_days`, ADR-023, PR #52) | **Ran** on dev (2026-12-05) and **no saving was measurable**: `find_corrections` takes ~2.9 s median whether the window is 35 days, 0 days or the whole 52-date history (6 reps each, overlapping ranges); whole-job `silver_gold` with nothing pending was 22 s both bounded and unbounded. Planning is not recorded in `ops.task_runs` at all, so the "planning step got faster" claim is **not measurable** from that table. The growth-with-history the ADR argues against is unverified at this size, not disproved ([evidence](verify_pr52.md)) |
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
- [x] Code organisation: layered `lakehouse` package with enforced import direction, Gold table registry + one function per step, Silver DQ outputs written once per day, measured post-activation steps (ADR-018..020) — ✅ ran on Databricks, −27% per date ([ETL benchmark](benchmark_etl.md))
- [x] Operating cost: skip empty scheduled runs (ADR-021), cost section; release tags + code rollback workflow (ADR-022); `ruff format --check` in CI
- [x] Decisions that were implicit written down: Silver state model and where the replay rules
      come from (ADR-023), why not Lakeflow Declarative Pipelines (ADR-024), retention / erasure /
      PII access audit design (ADR-025); bounded correction-detection window; date planning from
      every required feed, not only `loans` — ✅ both ran on Databricks: the wider date spine is
      proven, the bounded window showed no measurable saving ([verify_pr52.md](verify_pr52.md))
- [x] Loan balance no longer drops silently: attribute errors keep the row with `dq_warnings`, Silver gate checks the quarantined loan balance against the file total (ADR-026) — integration-tested on local Delta, not yet run on Databricks
- [ ] Implement ADR-025 (erasure job + `ops.erasure_log`) on a workspace with real UC groups
- [ ] Azure Databricks deployment (ADLS Gen2, Terraform, service principal)
- [ ] Streaming AML alerts

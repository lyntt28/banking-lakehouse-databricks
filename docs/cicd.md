# CI/CD and running the project

Moved from the README.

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


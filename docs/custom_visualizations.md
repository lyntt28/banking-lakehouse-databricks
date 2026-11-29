# Custom visualizations (Vega-Lite) for the 3 dashboards

Goal: bring the AI/BI (Lakeview) dashboards close to the original HTML / Chart.js design
without Databricks Apps or extra infrastructure. Business logic and Gold marts are unchanged.

## What Databricks documents (checked 2026-11-28)

Source: https://docs.databricks.com/aws/en/dashboards/manage/visualizations/custom-visualizations
and https://docs.databricks.com/aws/en/dashboards/manage/visualizations/types

- Custom visualizations are **Public Preview**. They are created in the dashboard editor:
  select a dataset → **Custom Viz** (Advanced) → declare **Fields** (each has a Name) → paste a
  Vega-Lite JSON spec that references fields by Name.
- The dashboard theme (fonts, grid lines, transparent background, light/dark) is inherited.
- Cross-filter / drill-through work by default for single-view specs. Layered specs (most of
  ours) do not cross-filter unless they declare `databricks_mark_selection`.
- **Treemaps are not supported** → the Overdue branch treemap stays a ranked bar chart (same
  rules: exclude 000, > 10,000 USD, Top 5 by ratio).
- Native options we keep: counter (value + comparison + conditional formatting), combo with
  **Enable dual axis**, bar Stack / Group, pie, multiple pages.
- **Not documented:** how a Custom Viz widget is serialized in `.lvdash.json`. The format was
  taken from a dashboard exported from a workspace sandbox (widgetType `custom-vega-viz`), and
  the generator now writes Custom Viz widgets **directly** into the dashboard files
  (`Dash.custom_viz`). No manual paste in the UI.

## Generated files

`PYTHONPATH=src python -m common.lakeview` writes:

- `dashboards/*.lvdash.json` — native dashboards (Deposit now has 2 pages, like the original
  tabs) plus helper datasets `card_kpi_cards`, `dep_kpi_cards`, `ovd_kpi_cards` (one row per
  KPI: value + up to 3 comparisons + 2 notes, built from the existing KPI / comparison datasets).
- `dashboards/custom_viz/<dashboard>/<widget>.json` — Vega-Lite specs.
- `dashboards/custom_viz/README.md` — for every spec: page, native widget it replaces, dataset,
  Fields to declare (Name = column name).

| Visual | Spec | Dataset |
|---|---|---|
| KPI card with value + green/red comparisons + target notes | `kpi_*.json` | `*_kpi_cards` |
| Semicircle gauge (Deposit target achievement) | `gauge_all/casa/tda.json` | `dep_gauges` |
| Grouped + stacked bar, this year vs last year | `retail_deposit/monthly_years.json` | `dep_monthly` |
| Dual-axis combo with value labels | `ovd_daily_trend`, `ovd_monthly_trend`, `term_combo` | same names |
| Stacked bar + dashed Total line | `card_business/new_acquisition.json` | `card_new_acq` |
| Donut with % in the centre | `card_business/donut_*.json` | `card_mix_*` |
| Comparison table, green/red (red = risk up) | `card_business/risk_compare.json` | `card_risk_compare` |

Colors come from the original HTML (`CARD_COLORS`, `DEP_COLORS`, `OVD_COLORS`).

## Applying

1. `PYTHONPATH=src python -m common.lakeview` regenerates dashboards + specs.
2. `databricks bundle deploy -t dev` deploys the dashboards with the Custom Viz widgets.
3. Open each dashboard and check every Custom Viz renders (checklist below). Spec files in
   `dashboards/custom_viz/` are a read-only export for review / paste-back debugging.

## Validation done locally
- Every spec compiles with Vega-Lite 5.21 (`node compile_all.js dashboards/custom_viz`).
- Prototype renders (sample data) checked visually: KPI card, gauge, comparison table,
  dual-axis combo, stacked + total, donut, grouped stacked years.
- `tests/test_lakeview.py::test_custom_viz_fields_exist_in_datasets` — every field a spec reads
  exists in its dataset; KPI-card datasets return one row per KPI.
- Verified on the workspace: serialization format (sandbox dashboard), legend position.
- **Not yet verified:** the full set of widgets rendering on the deployed dev dashboards
  (Card Business, Retail Deposit, Card Overdue Tracking), light + dark theme. To do after the
  next pipeline run; add screenshots to `docs/images/`.

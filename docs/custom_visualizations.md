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
  rules: exclude head office 000, > 10,000 USD, Top 5 by ratio).
- Native options we keep: counter (value + comparison + conditional formatting), combo with
  **Enable dual axis**, bar Stack / Group, pie, multiple pages.
- **Widget format:** not in the public docs. It was taken from a widget created in the UI and
  read back through the Lakeview API (`widgetType: custom-vega-viz`, spec as a string, data
  named `databricks_query`, fields under `encodings.fields`). The generator now writes these
  widgets directly into `dashboards/*.lvdash.json` (`Dash.custom_viz` in
  `src/lakehouse/bi/lakeview/core.py`); there is no manual paste step.

## Generated files

`PYTHONPATH=src python -m lakehouse.bi.lakeview` writes:

- `dashboards/*.lvdash.json` — the dashboards, Custom Viz widgets included, plus helper
  datasets `card_kpi_cards`, `dep_kpi_cards`, `ovd_kpi_cards` (one row per KPI: value + up to 3
  comparisons + notes, built from the existing KPI / comparison datasets).
- `dashboards/custom_viz/<dashboard>/<widget>.json` — the same Vega-Lite specs as separate
  files, so CI can compile them (`tools/compile_vega_specs.js`) and reviewers can diff them.
- `dashboards/custom_viz/README.md` — for every spec: page, dataset, Fields.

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
1. Regenerate: `PYTHONPATH=src python -m lakehouse.bi.lakeview` (CI fails if the committed
   files differ from the generator: `tests/test_lakeview.py`).
2. `databricks bundle deploy -t <target>` publishes the dashboards (`resources/dashboards.yml`).
   Edits made in the UI are overwritten by the next deploy: change the Python, not the UI.

## Validation done locally
- Every spec compiles with Vega-Lite 5.21 (`node tools/compile_vega_specs.js dashboards/custom_viz`).
- Prototype renders (sample data) checked visually: KPI card, gauge, comparison table,
  dual-axis combo, stacked + total, donut, grouped stacked years.
- `tests/test_lakeview.py::test_custom_viz_fields_exist_in_datasets` — every field a spec reads
  exists in its dataset; KPI-card datasets return one row per KPI.
- Deployed by the bundle and opened on the dev workspace; README screenshots are rendered from
  the generated specs with real `bank_dev` data.

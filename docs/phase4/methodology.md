# Phase 4 methodology - Interactive UI

## Scope

`group01_jcf_analytics_app.py` is a Streamlit app for non-technical executives,
launched with `uv run primal ui` (or `uv run streamlit run group01_jcf_analytics_app.py`).
It opens the warehouse **read-only**, so it can never change pipeline data, and its
sidebar selects the group and database.

## Views

| Tab | Purpose | What it shows |
| --- | --- | --- |
| Bronze | Prove raw landing and lineage | Audit pass/fail, rows per table, ingestion manifest with timestamps, raw row preview (allow-listed tables, bounded row count) |
| Silver | Look up CDC status history | Filter by person name (case-insensitive), division and Active/Expired state; counts of active vs expired SCD Type 2 versions |
| Gold | Executive analytics | KPI cards (murder leader, wanted apprehension %, case resolution %, cumulative fines), division ranking by year and category, fine running total and moving average, resolution table |

## Design decisions

- The app reuses the pipeline's own functions (`audit`, `crime_rankings`,
  `fine_trends`, `resolution_metrics`) instead of re-writing the SQL, so the UI and
  the CLI cannot disagree.
- User input never reaches SQL as text: filters are bound parameters, and the Bronze
  table picker only accepts names from an allow-list.
- Missing layers produce a message naming the command to run, not a stack trace.
- The fine running total and the per-offence values are drawn on separate charts,
  because their scales differ by an order of magnitude.

## Tests

`tests/gold/test_pipeline.py` exercises the app's read functions directly (Bronze
summary and preview, Silver history filters, Gold KPIs) against synthetic data.

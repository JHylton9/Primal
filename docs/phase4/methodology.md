# Phase 4 methodology - Interactive UI

## Scope

`group01_jcf_analytics_app.py` is a Streamlit app for non-technical executives,
launched with `uv run primal ui` (or `uv run streamlit run group01_jcf_analytics_app.py`).
It opens the warehouse **read-only**, so it can never change pipeline data, and its
sidebar selects the group and database.

## Views

| Tab | Purpose | What it shows |
| --- | --- | --- |
| Bronze: raw landing | Prove raw landing and lineage | Audit pass/fail, rows per table, ingestion manifest with timestamps, raw row preview (allow-listed tables, bounded row count). Column names stay raw on purpose: this tab shows the source as it landed |
| Silver: case history | Look up CDC status history | Filter by person name (case-insensitive), division and Active/Expired state; counts of active and expired versions; a status timeline with one bar per SCD Type 2 version (gold = active, slate = expired); the version table |
| Gold: analytics | Executive analytics | A band of four headline figures (murder leader, wanted apprehension rate, case resolution rate, total of scheduled fines); division ranking by year and category, sorted highest first; fine running total and 3-offence moving average; resolution table. Each table can be downloaded as CSV |

The header shows when the data was last loaded (latest Bronze manifest timestamp), so a
reader knows how current the figures are.

## Design decisions

- The app reuses the pipeline's own functions (`audit`, `crime_rankings`,
  `fine_trends`, `resolution_metrics`) instead of re-writing the SQL, so the UI and
  the CLI cannot disagree.
- User input never reaches SQL as text: filters are bound parameters, and the Bronze
  table picker only accepts names from an allow-list.
- Missing layers produce a message naming the command to run, not a stack trace.
- The fine running total and the per-offence values are drawn on separate charts,
  because their scales differ by an order of magnitude.
- Visual identity ("night shift duty board"): police-uniform navy background, badge
  gold as the single accent, Barlow Semi Condensed for headings and figures, Public Sans
  for text. The theme lives in `.streamlit/config.toml`; fonts are bundled in
  `static/fonts/` (SIL Open Font License), so the app looks the same offline.
- Tables shown to executives use plain-language headers ("Change vs prior year"
  rather than `year_over_year_pct_change`) and formatted values; headline figures are
  rounded for a single glance, while the tables keep full precision.

## Tests

`tests/gold/test_pipeline.py` exercises the app's read functions directly (Bronze
summary and preview, Silver history filters, Gold KPIs) against synthetic data.

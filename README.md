# Primal - Big Data Analysis (AAI4002) Capstone Project

Jaydon Hylton - 2210144
Javaiane Robinson - 2304749
Chadwick Cox - 1800729

Primal is the JCF medallion pipeline: raw Bronze landing with lineage metadata,
Silver cleansing and SCD Type 2 history, Gold star-schema analytics, and an
interactive UI, all on DuckDB.

## Repository layout

```text
src/primal/
  cli.py            `primal <command>` entry point (`primal --help`)
  config.py         default group, data paths
  db.py             shared helpers: schema naming rules, identifier quoting
  bronze/           Phase 1 - sources.py (contract), ingest.py, audit.py
  silver/           Phase 2 - cleansing, JSON unnesting, CDC + SCD Type 2
  gold/             Phase 3 - star schema and window analytics
  validate.py       the brief's validation Suites A-C, with automatic checks
group01_jcf_analytics_app.py  Phase 4 executive UI
tests/<layer>/      unit tests per layer (synthetic fixtures only)
docs/
  group01_schema_docs.md   data dictionary across all layers
  phase1/                  Bronze methodology and verification
  phase2/                  Silver methodology and results
  phase3/, phase4/         Gold and UI methodology
  validation/              output of `primal validate` (Suites A-C)
  group01_contribution_report.md
data/raw/           supplied extracts (git-ignored; copy in locally)
```

## Setup and use

Python 3.11+ and uv are required. Place the extracts in `data/raw/`:

- `jcf_traffic_fines.csv`
- `jcf_division_crime_stats.json`
- `jcf_persons_operational.duckdb`

```powershell
uv sync --locked
uv run primal run                 # Bronze -> Silver -> Gold -> validate, in one go
uv run primal bronze ingest
uv run primal bronze audit
uv run primal silver build
uv run primal gold build
uv run primal gold analytics
uv run primal validate            # writes docs/validation/group01_validation_results.md
uv run streamlit run group01_jcf_analytics_app.py
uv run pytest
uv run ruff check .
```

The group defaults to `group01`; the database is `data/group01_jcf.duckdb` and the
schema is `group01_bronze`. Every command accepts `--database` and `--group`.
`bronze ingest` also accepts `--raw-dir` and `--source-schema` (default `main`).

Close/checkpoint the operational source database before ingestion. The pipeline
reads sources without modifying them. Identical inputs are skipped on retry;
changed extracts append complete snapshots. All five tables commit together.
Schema mismatches or malformed inputs roll back the batch.

`silver build` refuses to run unless the Bronze audit passes, then rebuilds every
Silver table from the latest Bronze snapshot in one transaction. It commits only when
all data-quality checks report zero violations; otherwise previous Silver tables remain.

The audit prints JSON with counts, latest ingestion times, missing metadata and
manifest reconciliation. It exits unsuccessfully on invalid metadata or mismatched
counts. Raw records and generated databases/reports are excluded from Git.

`gold build` rebuilds the star schema from the current Silver tables in one
transaction. `gold analytics` prints division rankings, fine-tier windows, and
resolution rates as JSON.

`uv run primal ui` opens `group01_jcf_analytics_app.py` on the same warehouse.
Bronze shows raw rows, counts, and audit timestamps. Silver filters SCD Type 2
history by name or division and separates active records from expired ones. Gold
shows ranking tables, fine trends, and executive KPI cards. The app only reads
the database.

## Verified source counts

| Bronze table | Rows from supplied extracts |
| --- | ---: |
| `b_traffic_fines` | 20 |
| `b_division_crime_stats` | 1 complete nested JSON document |
| `b_raw_wanted_persons` | 7 |
| `b_raw_missing_persons` | 5 |
| `b_cdc_person_status_events` | 5 |


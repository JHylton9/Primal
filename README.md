# Primal - Big Data Analysis (AAI4002) Capstone Project

Jaydon Hylton - 2210144
Javaiane Robinson - 2304749
Chadwick Cox - 1800729

Primal implements the JCF medallion pipeline's first phase: faithful raw ingestion
into DuckDB Bronze tables with lineage metadata and automated verification.

## Setup and use

Python 3.11+ and uv are required. Plac extracts in `data/raw/`:

- `jcf_traffic_fines.csv`
- `jcf_division_crime_stats.json`
- `jcf_persons_operational.duckdb`

```powershell
uv sync --locked
uv run python main.py ingest
uv run python main.py audit
uv run python -m unittest discover -s tests -v
```

The group defaults to `group01`; the database is `data/group01_jcf.duckdb` and the
schema is `group01_bronze`. Both commands accept `--database` and `--group`.
Ingestion also accepts `--raw-dir` and `--source-schema` (default `main`).

Close/checkpoint the operational source database before ingestion. The pipeline
reads sources without modifying them. Identical inputs are skipped on retry;
changed extracts append complete snapshots. All five tables commit together.
Schema mismatches or malformed inputs roll back the batch.

The audit prints JSON with counts, latest ingestion times, missing metadata and
manifest reconciliation. It exits unsuccessfully on invalid metadata or mismatched
counts. Raw records and generated databases/reports are excluded from Git.

## Verified source counts

| Bronze table | Rows from supplied extracts |
| --- | ---: |
| `b_traffic_fines` | 20 |
| `b_division_crime_stats` | 1 complete nested JSON document |
| `b_raw_wanted_persons` | 7 |
| `b_raw_missing_persons` | 5 |
| `b_cdc_person_status_events` | 5 |


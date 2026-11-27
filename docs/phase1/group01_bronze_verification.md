# Primal - Group 01 Bronze verification

| Table | Landed rows | Missing audit metadata | Count reconciliation |
| --- | ---: | ---: | --- |
| `b_traffic_fines` | 20 | 0 | Pass |
| `b_division_crime_stats` | 1 | 0 | Pass |
| `b_raw_wanted_persons` | 7 | 0 | Pass |
| `b_raw_missing_persons` | 5 | 0 | Pass |
| `b_cdc_person_status_events` | 5 | 0 | Pass |

- CSV headers and every field matched the source, including whitespace and duplicates.
- The complete JSON text matched the source without flattening the nested array.
- Every operational source row matched its landed counterpart, including duplicate multiplicity.
- Source column types were preserved; all landed rows had the required audit columns.
- SHA-256 checks confirmed the local input copies match the supplied originals.
- Read-only ingestion left the source files unchanged.
- A second ingestion skipped all five tables and appended zero rows.
- All five audit checks passed with counts matching the ingestion manifest.

Run `uv run python main.py audit` to inspect the current local database. Raw person
records, local file paths and database binaries are excluded from this report and
from version control. Automated tests use temporary synthetic fixtures and run with
`uv run python -m unittest discover -s tests -v`.

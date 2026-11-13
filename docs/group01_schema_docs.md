# Primal - Group 01 Bronze schema


| Table | Source columns and preserved types |
| --- | --- |
| `b_traffic_fines` | `CONS_NUM`, `DESCRIPTION`, `FINE_AMOUNT`, `POINTS`, `MCA`, `SECTION_OF_RTA`: all `VARCHAR` |
| `b_division_crime_stats` | `raw_document JSON`: complete nested source array |
| `b_raw_wanted_persons` | `person_id INTEGER`, `name VARCHAR`, `offence VARCHAR`, `division VARCHAR`, `date_listed DATE`, `status VARCHAR` |
| `b_raw_missing_persons` | `person_id INTEGER`, `name VARCHAR`, `gender VARCHAR`, `age INTEGER`, `division VARCHAR`, `date_reported DATE`, `status VARCHAR` |
| `b_cdc_person_status_events` | `event_id INTEGER`, `person_id INTEGER`, `record_type VARCHAR`, `name VARCHAR`, `offence_or_age VARCHAR`, `division VARCHAR`, `previous_status VARCHAR`, `new_status VARCHAR`, `event_type VARCHAR`, `event_timestamp TIMESTAMP` |

`b_ingestion_manifest` is pipeline metadata, with `source_filename VARCHAR`,
`source_sha256 VARCHAR`, `table_name VARCHAR`, `row_count BIGINT` and
`ingested_at TIMESTAMP`. Its primary key is
`(source_filename, source_sha256, table_name)`.

The CSV and JSON tables originate from their corresponding named extracts. All
three operational tables originate from `jcf_persons_operational.duckdb`, schema
`main`. Source nulls, text anomalies and repeated records are preserved.

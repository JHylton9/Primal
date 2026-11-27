# Primal - Group 01 schema and data dictionary

## Bronze (`group01_bronze`)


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

## Silver (`group01_silver`)

Every Silver table is rebuilt from the **latest** Bronze snapshot of its source and
carries `source_filename` (and `ingested_at` where the grain is one source row) for lineage.

### `s_traffic_fines` - one row per offence

| Column | Type | Source / rule |
| --- | --- | --- |
| `offence_code` | `INTEGER` | `CONS_NUM`; unique, not null |
| `description` | `VARCHAR` | `DESCRIPTION`; trimmed, internal whitespace collapsed |
| `fine_amount_jmd` | `DECIMAL(14,2)` | `FINE_AMOUNT`; `$`, `J$`, `JMD`, commas and spaces removed |
| `demerit_points` | `INTEGER` | `POINTS`; whole numbers only |
| `is_mca` | `BOOLEAN` | `MCA`; `Y`/`N` |
| `section_of_rta` | `VARCHAR` | `SECTION_OF_RTA` (Road Traffic Act section) |

### `s_division_crime_stats` - one row per division x year x crime category

| Column | Type | Source / rule |
| --- | --- | --- |
| `division` | `VARCHAR` | `division` |
| `year` | `INTEGER` | from the `stats_YYYY` key |
| `crime_category` | `VARCHAR` | key inside `stats_YYYY`, snake_case (`murder`, `shooting`, `persons_injured`, `rape`, `robbery`, `break_in`) |
| `incident_count` | `INTEGER` | non-negative whole number |

### `s_division_crime_totals` - one row per division x year

| Column | Type | Source / rule |
| --- | --- | --- |
| `division`, `year` | `VARCHAR`, `INTEGER` | as above |
| `grand_total` | `INTEGER` | `grand_total`; **excludes `persons_injured`** (victims of shootings, not separate incidents) - verified for every division-year |
| `reported_pct_change` | `DECIMAL(7,2)` | `pct_change_total` in percentage points (`-24.5%` -> `-24.50`), on the later year only; reconciled against the totals |

### `s_person_history` - SCD Type 2, one row per version of a person

| Column | Type | Source / rule |
| --- | --- | --- |
| `person_key` | `VARCHAR` | `record_type-person_id`, e.g. `WANTED-101`; the two registers number people independently |
| `person_id` | `INTEGER` | source id |
| `record_type` | `VARCHAR` | `WANTED` or `MISSING` |
| `person_name` | `VARCHAR` | source casing preserved (whitespace cleaned) |
| `person_name_key` | `VARCHAR` | upper-case name for case-insensitive search and joins |
| `gender`, `age` | `VARCHAR`, `BIGINT` | missing persons only; CDC `offence_or_age` supplies age |
| `offence` | `VARCHAR` | wanted persons only; CDC `offence_or_age` supplies offence |
| `division` | `VARCHAR` | division for this version |
| `current_status` | `VARCHAR` | status during this version (`WANTED`, `APPREHENDED`, `MISSING`, `LOCATED_SAFE`, ...) |
| `valid_from` | `TIMESTAMP` | listed/reported date (midnight) for the first version; `event_timestamp` after |
| `valid_to` | `TIMESTAMP` | next version's `valid_from`; `NULL` for the current version |
| `is_current` | `BOOLEAN` | `valid_to IS NULL`; exactly one per person |
| `version` | `BIGINT` | 1, 2, ... per person |
| `change_type` | `VARCHAR` | `INITIAL_LOAD`, `INSERT` or `UPDATE` |
| `change_event_id` | `BIGINT` | CDC `event_id` that opened the version; `NULL` for the initial load |

Intervals are half-open (`valid_from <= t < valid_to`), so consecutive versions share a
boundary but never overlap. `previous_status = 'NONE'` on an `INSERT` means the person
did not previously exist; it produces no history row.


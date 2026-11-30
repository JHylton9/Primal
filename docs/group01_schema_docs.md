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


## Gold (`group01_gold`)

Gold tables are rebuilt from the current Silver tables. Surrogate keys are assigned
in sorted business-key order so they remain stable when rebuilding the same inputs.

### Dimensions

#### `dim_division` - one row per division

| Column | Type | Source / rule |
| --- | --- | --- |
| `division_key` | `BIGINT` | Gold surrogate key, assigned in sorted division order |
| `division` | `VARCHAR` | Distinct division from crime statistics or person history |

#### `dim_crime_category` - one row per crime category

| Column | Type | Source / rule |
| --- | --- | --- |
| `crime_category_key` | `BIGINT` | Gold surrogate key, assigned in sorted category order |
| `crime_category` | `VARCHAR` | Distinct Silver crime category |

#### `dim_offence` - one row per offence

| Column | Type | Source / rule |
| --- | --- | --- |
| `offence_key` | `BIGINT` | Gold surrogate key |
| `offence_code` | `INTEGER` | Silver offence code |
| `description` | `VARCHAR` | Offence description |
| `fine_amount_jmd` | `DECIMAL(14,2)` | Fine amount in Jamaican dollars |
| `demerit_points` | `INTEGER` | Demerit points |
| `is_mca` | `BOOLEAN` | Whether the offence is under the MCA |
| `section_of_rta` | `VARCHAR` | Road Traffic Act section |

#### `dim_person_status` - one row per record type and status combination

| Column | Type | Source / rule |
| --- | --- | --- |
| `person_status_key` | `BIGINT` | Gold surrogate key |
| `record_type` | `VARCHAR` | `WANTED` or `MISSING` |
| `current_status` | `VARCHAR` | Status found in Silver person history |

### Facts

#### `fact_crime_category` - one row per division x year x crime category

| Column | Type | Source / rule |
| --- | --- | --- |
| `division_key` | `BIGINT` | Foreign key to `dim_division` |
| `crime_category_key` | `BIGINT` | Foreign key to `dim_crime_category` |
| `division` | `VARCHAR` | Division label for convenient querying |
| `year` | `INTEGER` | Crime statistics year |
| `crime_category` | `VARCHAR` | Crime category label |
| `incident_count` | `INTEGER` | Incident count for this division, year and category |

#### `fact_divisional_crime` - one row per division x year

| Column | Type | Source / rule |
| --- | --- | --- |
| `division_key` | `BIGINT` | Foreign key to `dim_division` |
| `division` | `VARCHAR` | Division label |
| `year` | `INTEGER` | Crime statistics year |
| `<category>_<year>` | `BIGINT` | Dynamically generated measure for each Silver category and year, such as `murder_2026` |
| `grand_total` | `INTEGER` | Reported division-year total from Silver |
| `reported_pct_change` | `DECIMAL(7,2)` | Reported percentage change from Silver |

The wide crime fact supports the prescribed `murder_2026` validation query.
A `<category>_<year>` measure is populated on the matching `year` row, so filter
to that year when reading one measure. Detailed category analysis should use
`fact_crime_category`.

#### `fact_fine_tier` - one row per offence, ordered by fine tier

| Column | Type | Source / rule |
| --- | --- | --- |
| `offence_key` | `BIGINT` | Foreign key to `dim_offence` |
| `offence_code` | `INTEGER` | Offence code |
| `description` | `VARCHAR` | Offence description |
| `fine_amount_jmd` | `DECIMAL(14,2)` | Fine amount |
| `demerit_points` | `INTEGER` | Demerit points |
| `is_mca` | `BOOLEAN` | MCA indicator |
| `section_of_rta` | `VARCHAR` | Road Traffic Act section |
| `penalty_tier` | `BIGINT` | Row number ordered by fine amount, points and offence code |
| `cumulative_fines_jmd` | `DECIMAL` | Running sum of fines through the current tier |
| `three_offence_average_jmd` | `DOUBLE` | Average fine for the current and up to two preceding tiers |

#### `fact_person_status_history` - one row per SCD Type 2 history version

| Column | Type | Source / rule |
| --- | --- | --- |
| `person_key` | `VARCHAR` | Person identifier from Silver history |
| `person_id` | `INTEGER` | Source person ID |
| `record_type` | `VARCHAR` | `WANTED` or `MISSING` |
| `person_name` | `VARCHAR` | Person name |
| `person_name_key` | `VARCHAR` | Upper-case name for case-insensitive search |
| `offence` | `VARCHAR` | Wanted-person offence, when applicable |
| `gender` | `VARCHAR` | Missing-person gender, when applicable |
| `age` | `BIGINT` | Missing-person age, when applicable |
| `division_key` | `BIGINT` | Nullable foreign key to `dim_division` |
| `division` | `VARCHAR` | Division label for this history version |
| `person_status_key` | `BIGINT` | Nullable foreign key to `dim_person_status` |
| `current_status` | `VARCHAR` | Status during this history version |
| `valid_from`, `valid_to` | `TIMESTAMP` | Half-open validity interval; current row has `valid_to = NULL` |
| `is_current` | `BOOLEAN` | True for the current version |
| `version` | `BIGINT` | Version number for the person |
| `change_type` | `VARCHAR` | `INITIAL_LOAD`, `INSERT` or `UPDATE` |
| `change_event_id` | `BIGINT` | CDC event that opened the version; null for initial load |

### Analytics definitions

- **Crime rankings:** compare each division with its prior available year within
  each crime category. Division share is the division's percentage of the total
  for that year and category. Rankings use both `RANK()` and `DENSE_RANK()`.
- **Fine trends:** offences are ordered by fine amount, demerit points and offence
  code. Running totals use `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.
  The three-offence moving average uses `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW`.
- **Resolution rates:** calculations use only current person-history rows, so each
  person is counted once. `APPREHENDED` resolves a wanted case; `LOCATED_SAFE`
  resolves a missing-person case. Apprehension percentage is reported for wanted
  cases only. Resolution percentage applies to both record types.
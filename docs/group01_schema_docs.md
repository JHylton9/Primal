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

Gold is a star schema rebuilt from Silver in one transaction. **Dimensions describe**
(who, where, what); **facts measure** (how many, how much) and hold surrogate keys plus
measures only. The one deliberate exception is `fact_divisional_crime`, which keeps the
`division` label because the brief's validation query (Suite C) selects it directly.
Surrogate keys are assigned in sorted business-key order, so rebuilding the same inputs
gives the same keys. The build commits only when every Gold quality check passes:
no orphan keys, no rows lost from Silver, one row per division in
`fact_divisional_crime`, one current version per person, and category counts that add
up to the reported grand totals.

```text
                 dim_crime_category                     dim_offence
                         |                                   |
dim_division --- fact_crime_category                  fact_fine_tier
     |  \
     |   fact_divisional_crime (wide, one row per division)
     |
fact_person_status_history --- dim_person
                         \----- dim_person_status
```

### Dimensions

#### `dim_division` - one row per division (conformed across crime and person data)

| Column | Type | Rule |
| --- | --- | --- |
| `division_key` | `BIGINT` | Surrogate key, sorted division order |
| `division` | `VARCHAR` | Every division named in crime statistics or person history (13) |

#### `dim_crime_category` - one row per crime category

| Column | Type | Rule |
| --- | --- | --- |
| `crime_category_key` | `BIGINT` | Surrogate key |
| `crime_category` | `VARCHAR` | `break_in`, `murder`, `persons_injured`, `rape`, `robbery`, `shooting` |
| `counts_toward_total` | `BOOLEAN` | `FALSE` for `persons_injured` (victims, not separate incidents) |

#### `dim_offence` - one row per traffic offence

| Column | Type | Rule |
| --- | --- | --- |
| `offence_key` | `BIGINT` | Surrogate key |
| `offence_code` | `INTEGER` | Fine schedule code (`CONS_NUM`) |
| `description` | `VARCHAR` | Offence description |
| `section_of_rta` | `VARCHAR` | Road Traffic Act section |
| `is_mca` | `BOOLEAN` | MCA indicator from the schedule |

#### `dim_person` - one row per person (latest attributes)

| Column | Type | Rule |
| --- | --- | --- |
| `person_dim_key` | `BIGINT` | Surrogate key |
| `person_key` | `VARCHAR` | Natural key `record_type-person_id`, e.g. `WANTED-101` |
| `person_id`, `record_type` | `INTEGER`, `VARCHAR` | Source id and register (`WANTED`/`MISSING`) |
| `person_name`, `person_name_key` | `VARCHAR` | Source casing; upper-case search key |
| `gender`, `age`, `offence` | `VARCHAR`, `BIGINT`, `VARCHAR` | Register-specific attributes |

#### `dim_person_status` - one row per register and status

| Column | Type | Rule |
| --- | --- | --- |
| `person_status_key` | `BIGINT` | Surrogate key |
| `record_type`, `status` | `VARCHAR` | e.g. `WANTED` / `APPREHENDED` |
| `is_resolved` | `BOOLEAN` | `TRUE` for `APPREHENDED` (wanted) and `LOCATED_SAFE` (missing); the single definition of a resolved case |

### Facts

#### `fact_crime_category` - grain: division x year x crime category

| Column | Type | Rule |
| --- | --- | --- |
| `division_key`, `crime_category_key` | `BIGINT` | Keys to `dim_division`, `dim_crime_category` |
| `year` | `INTEGER` | Degenerate time dimension |
| `incident_count` | `INTEGER` | Measure |

#### `fact_divisional_crime` - grain: one row per division (wide)

| Column | Type | Rule |
| --- | --- | --- |
| `division_key` | `BIGINT` | Key to `dim_division` |
| `division` | `VARCHAR` | Kept for the brief's Suite C query |
| `<category>_<year>` | `INTEGER` | One column per category and year, e.g. `murder_2026`; `NULL` if not reported (never a false 0) |
| `grand_total_<year>` | `INTEGER` | Reported total for that year |
| `reported_pct_change_<latest year>` | `DECIMAL(7,2)` | Reported % change in grand total, percentage points |

#### `fact_fine_tier` - grain: one row per offence, in penalty-tier order

| Column | Type | Rule |
| --- | --- | --- |
| `offence_key` | `BIGINT` | Key to `dim_offence` |
| `penalty_tier` | `BIGINT` | Order by fine amount, then demerit points, then offence code |
| `fine_amount_jmd` | `DECIMAL(14,2)` | Measure |
| `demerit_points` | `INTEGER` | Measure |
| `cumulative_fines_jmd` | `DECIMAL` | `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` |
| `three_offence_average_jmd` | `DECIMAL(14,2)` | `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` |

#### `fact_person_status_history` - grain: one row per SCD Type 2 version

| Column | Type | Rule |
| --- | --- | --- |
| `person_dim_key` | `BIGINT` | Key to `dim_person` |
| `division_key` | `BIGINT` | Key to `dim_division` (division during this version) |
| `person_status_key` | `BIGINT` | Key to `dim_person_status` |
| `version` | `BIGINT` | 1, 2, ... per person |
| `valid_from`, `valid_to` | `TIMESTAMP` | Half-open interval; current version has `valid_to = NULL` |
| `is_current` | `BOOLEAN` | Exactly one per person |
| `change_type`, `change_event_id` | `VARCHAR`, `BIGINT` | What opened the version |
| `days_in_status` | `DECIMAL(10,2)` | Measure; `NULL` while the version is open |

### Analytics definitions

- **Crime rankings:** each division's incident count per category and year, its change
  from the prior year (`LAG`), its share of that year's category total
  (`SUM() OVER (PARTITION BY ...)`), and its position by `RANK()` and `DENSE_RANK()`.
- **Fine trends:** offences in penalty-tier order with the running total and
  3-offence moving average (explicit `ROWS BETWEEN` frames).
- **Resolution rates:** current versions only, so each person counts once.
  Apprehension % applies to wanted persons; resolution % to both registers, using
  `dim_person_status.is_resolved`. Totals come from partitioned window sums.

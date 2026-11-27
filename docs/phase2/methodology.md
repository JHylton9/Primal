# Phase 2 methodology - Silver

## Scope

Phase 2 (`src/primal/silver/`) cleanses the Bronze landing tables, relationalizes the
nested crime JSON and applies the CDC person-status events as SCD Type 2 history.
`uv run primal silver build` performs a full, deterministic rebuild.

## Build sequence

1. Refuse to start unless the Bronze audit passes (quality gate in).
2. Register the cleansing macros (`sanitize.py`) on the connection.
3. Begin one transaction; rebuild each table from the latest Bronze snapshot.
4. Run every quality check; commit only if all report zero violations (quality gate out).
   Otherwise roll back, leaving the previous Silver tables untouched.

Reading only the latest snapshot matters because Bronze appends a complete snapshot
whenever a source file changes; reading all of Bronze would double-count.

## Cleansing rules

All rules are DuckDB SQL macros defined once and shared by every table:
`clean_text` (trim, collapse whitespace, map `''`/`NULL`/`N/A`/`NA`/`-` to NULL),
`parse_int` (whole numbers only; `2.5` is rejected rather than rounded), `parse_money`
(`$`, `J$`, `JMD`, separators; `DECIMAL` so Gold sums are exact), `parse_flag` and
`parse_pct`. `NONE` is not a null token: it is a meaningful CDC status.

A value that is present but cannot be parsed fails the build ("unparseable" checks)
instead of becoming NULL silently. Phantom rows (every business column empty after
cleansing) and exact duplicates are dropped and reported; a conflicting duplicate
(same offence code, different values) fails. Bronze headers are matched by normalized
name, so unformatted headers such as `' Fine Amount '` still resolve.

## JSON unnesting

The document is unnested in three levels with `unnest`, `json_keys` and dynamic JSON
paths: array -> division objects -> `stats_YYYY` blocks -> category counts. Years and
categories are discovered from the keys rather than hard-coded, and the output is long
format, so a new year or category arrives as rows rather than a schema change. Checks
reject unexpected keys, non-array documents, unparseable or negative counts, incomplete
category sets, a `grand_total` that differs from the category sum excluding
`persons_injured`, and a reported % change that disagrees with the totals.

## CDC and SCD Type 2

Starting states (wanted/missing registers) and CDC events are combined into one stream
per person, keyed by `(record_type, person_id)`, and ordered by time (`event_id` breaks
ties). Window functions then build the history: `last_value(... IGNORE NULLS)` carries
forward fields an event leaves empty, `lag` detects no-op updates (no version created),
and `lead` sets each version's `valid_to` to the next version's `valid_from`.

Each event must follow from the state before it. The build fails on an `UPDATE` with no
prior state, a `previous_status` that disagrees with the current status, an `INSERT` for
an existing person, an event earlier than the starting state, conflicting events sharing
an `event_id`, or unsupported event types. The output is verified to have exactly one
current version per person and contiguous, non-overlapping, positive-length intervals.

## Results on the supplied extracts

| Table | Rows | Notes |
| --- | ---: | --- |
| `s_traffic_fines` | 20 | no phantom rows or duplicates in the supplied file |
| `s_division_crime_stats` | 96 | 8 divisions x 2 years x 6 categories |
| `s_division_crime_totals` | 16 | totals and % changes reconcile for all divisions |
| `s_person_history` | 17 | 13 persons (7 wanted, 5 missing, 1 created by CDC), 5 events applied |

Validation Suite B returns two versions each for DAVE EDWARDS (`WANTED` 2026-01-10 ->
`APPREHENDED` 2026-03-01 09:30, current) and Tiana Williams (`MISSING` 2026-02-05 ->
`LOCATED_SAFE` 2026-03-04 11:00, current). Automated tests (`tests/silver/`) use
synthetic fixtures that add the anomalies the supplied files lack.

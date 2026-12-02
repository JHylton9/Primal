# Phase 3 methodology - Gold

## Scope

Phase 3 (`src/primal/gold/`) models the Silver tables as a star schema and answers the
brief's three operational questions with CTEs and window functions.
`uv run primal gold build` rebuilds the schema; `uv run primal gold analytics` prints the
analytics as JSON; `uv run primal validate` runs the brief's test queries.

## Dimensional model

Facts hold surrogate keys and measures; descriptive labels live in dimensions, so each
label is stored once and every fact is joined to the same conformed values. The
schema has five dimensions (`dim_division`, `dim_crime_category`, `dim_offence`,
`dim_person`, `dim_person_status`) and four facts, each with a stated grain:

| Fact | Grain | Measures |
| --- | --- | --- |
| `fact_crime_category` | division x year x category | `incident_count` |
| `fact_divisional_crime` | division | one column per category-year (e.g. `murder_2026`), yearly grand totals, % change |
| `fact_fine_tier` | offence | fine, points, running total, 3-offence moving average |
| `fact_person_status_history` | SCD Type 2 version | `days_in_status` |

`dim_division` is conformed: it includes every division named in crime statistics
and in person history (13), so person facts never lose their division.
Business rules are stored as dimension attributes rather than repeated in queries:
`dim_crime_category.counts_toward_total` records that grand totals exclude
`persons_injured`, and `dim_person_status.is_resolved` defines a resolved case.

`fact_divisional_crime` is deliberately wide with one row per division, so the
brief's Suite C query (`SELECT division, murder_2026 ... RANK() OVER (ORDER BY
murder_2026 DESC)`) ranks divisions correctly without a year filter. A category-year
that was not reported is `NULL`, never `0`, so it cannot be mistaken for "no incidents".
It keeps the `division` label because Suite C selects it directly.

## Quality gate

The build runs in one transaction and commits only if every check reports zero:
orphan foreign keys; rows lost between Silver and Gold for crime, fines and person
history; more than one row per division in `fact_divisional_crime`; persons without
exactly one current version; and counted categories that do not sum to the reported
grand total.

## Analytics

1. **Divisional crime ranking** (`crime_rankings`): a CTE pipeline computes the prior
   year's count with `LAG`, the division's share of the category-year total with
   `SUM() OVER (PARTITION BY year, crime_category)`, and its position with `RANK()`
   and `DENSE_RANK()`. The two differ only on ties: `RANK` skips positions after a tie,
   `DENSE_RANK` does not.
2. **Fine escalation** (`fine_trends`): offences are ordered into penalty tiers by fine
   amount, then demerit points, then code. The running total uses
   `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`; the 3-offence moving average uses
   `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW`. Explicit `ROWS` frames avoid the default
   `RANGE` frame, which would merge offences with equal fines.
3. **Operational resolution** (`resolution_metrics`): current versions only, one per
   person. Partitioned window totals give each division and register its number of
   people, apprehensions and resolutions, then the percentages.

## Validation

`uv run primal validate` runs the brief's Suites A-C verbatim (with the group
substituted), checks each result automatically and writes
`docs/validation/group01_validation_results.md`. The brief's Suite C ends after its CTE;
Group 01 completed it with `SELECT division, murder_2026, rk, drk FROM RankedDivisions
ORDER BY rk, division`, and the report marks the added line. `uv run primal run` runs
Bronze, Silver, Gold and validation in order.

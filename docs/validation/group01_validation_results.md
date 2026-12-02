# group01 pipeline validation results

Generated 2026-12-02 18:41 UTC by `uv run primal validate` against `group01_jcf.duckdb`.
Overall: **PASS**

## Suite A - Bronze metadata audit verification

```sql
SELECT 'b_traffic_fines' AS table_name, COUNT(*) AS row_count, MAX(ingested_at) AS
latest_ingest FROM group01_bronze.b_traffic_fines
UNION ALL
SELECT 'b_division_crime_stats', COUNT(*), MAX(ingested_at) FROM
group01_bronze.b_division_crime_stats;
```

| table_name | row_count | latest_ingest |
| --- | --- | --- |
| b_traffic_fines | 20 | 2026-11-19 20:06:35.736630 |
| b_division_crime_stats | 1 | 2026-11-19 20:06:35.736630 |

Automated checks: **PASS**

## Suite B - Silver SCD Type 2 history and timeline integrity

```sql
SELECT person_id, person_name, current_status, valid_from, valid_to, is_current
FROM group01_silver.s_person_history
WHERE person_name IN ('DAVE EDWARDS', 'Tiana Williams')
ORDER BY person_id, valid_from ASC;
```

| person_id | person_name | current_status | valid_from | valid_to | is_current |
| --- | --- | --- | --- | --- | --- |
| 101 | DAVE EDWARDS | WANTED | 2026-01-10 00:00:00 | 2026-03-01 09:30:00 | False |
| 101 | DAVE EDWARDS | APPREHENDED | 2026-03-01 09:30:00 | NULL | True |
| 201 | Tiana Williams | MISSING | 2026-02-05 00:00:00 | 2026-03-04 11:00:00 | False |
| 201 | Tiana Williams | LOCATED_SAFE | 2026-03-04 11:00:00 | NULL | True |

Automated checks: **PASS**

## Suite C - Gold window analytics and dense rank verification

```sql
WITH RankedDivisions AS (
 SELECT division, murder_2026,
 RANK() OVER (ORDER BY murder_2026 DESC) AS rk,
 DENSE_RANK() OVER (ORDER BY murder_2026 DESC) AS drk
 FROM group01_gold.fact_divisional_crime
)
-- Completed by Group 01: the brief's query ends after the CTE.
SELECT division, murder_2026, rk, drk FROM RankedDivisions ORDER BY rk, division;
```

| division | murder_2026 | rk | drk |
| --- | --- | --- | --- |
| St. James | 54 | 1 | 1 |
| St. Andrew South | 47 | 2 | 2 |
| St. Ann | 33 | 3 | 3 |
| Clarendon | 29 | 4 | 4 |
| St. Catherine North | 26 | 5 | 5 |
| Westmoreland | 23 | 6 | 6 |
| Hanover | 14 | 7 | 7 |
| Kingston Central | 8 | 8 | 8 |

Automated checks: **PASS**


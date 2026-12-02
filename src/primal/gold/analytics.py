"""Gold analytics for crime rankings, fine tiers, and case resolution."""

from pathlib import Path

import duckdb

from primal.db import layer_schema, quote


def _table(schema: str, name: str) -> str:
    """Return a safely quoted schema-qualified table name."""
    return f"{quote(schema)}.{quote(name)}"


def _query_rows(connection, sql: str) -> list[dict]:
    """Run a query and return its rows as dictionaries."""
    cursor = connection.execute(sql)
    column_names = [description[0] for description in cursor.description]
    return [dict(zip(column_names, row, strict=True)) for row in cursor.fetchall()]


def crime_rankings(connection, gold_schema: str) -> list[dict]:
    """Rank divisions by crime category and year.

    The year-over-year change compares each division/category with its prior
    available year. Division share is that division's percentage of the
    national total for the same year and category.
    """
    fact = _table(gold_schema, "fact_crime_category")
    divisions = _table(gold_schema, "dim_division")
    categories = _table(gold_schema, "dim_crime_category")

    return _query_rows(
        connection,
        f"""
        WITH annual AS (
            SELECT
                d.division,
                f.year,
                c.crime_category,
                f.incident_count
            FROM {fact} AS f
            JOIN {divisions} AS d USING (division_key)
            JOIN {categories} AS c USING (crime_category_key)
        ),
        comparisons AS (
            SELECT
                division,
                year,
                crime_category,
                incident_count,
                lag(incident_count) OVER (
                    PARTITION BY division, crime_category
                    ORDER BY year
                ) AS prior_year_count,
                sum(incident_count) OVER (
                    PARTITION BY year, crime_category
                ) AS category_year_total,
                rank() OVER (
                    PARTITION BY year, crime_category
                    ORDER BY incident_count DESC
                ) AS division_rank,
                dense_rank() OVER (
                    PARTITION BY year, crime_category
                    ORDER BY incident_count DESC
                ) AS division_dense_rank
            FROM annual
        )
        SELECT
            division,
            year,
            crime_category,
            incident_count,
            prior_year_count,
            CASE
                WHEN prior_year_count IS NULL OR prior_year_count = 0 THEN NULL
                ELSE round(
                    (incident_count - prior_year_count) * 100.0 / prior_year_count,
                    2
                )
            END AS year_over_year_pct_change,
            CASE
                WHEN category_year_total = 0 THEN NULL
                ELSE round(incident_count * 100.0 / category_year_total, 2)
            END AS division_share_pct,
            division_rank,
            division_dense_rank
        FROM comparisons
        ORDER BY year, crime_category, division_rank, division
        """,
    )


def fine_trends(connection, gold_schema: str) -> list[dict]:
    """Return fine amounts in penalty-tier order with window measures.

    Both window frames are explicit. The moving average includes the current
    offence and up to two preceding offences, for a maximum of three rows.
    """
    fact = _table(gold_schema, "fact_fine_tier")
    offences = _table(gold_schema, "dim_offence")

    return _query_rows(
        connection,
        f"""
        SELECT
            f.penalty_tier,
            o.offence_code,
            o.description,
            f.fine_amount_jmd,
            f.demerit_points,
            f.cumulative_fines_jmd,
            f.three_offence_average_jmd,
            sum(f.fine_amount_jmd) OVER (
                ORDER BY f.penalty_tier
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS verified_running_total_jmd,
            CAST(round(avg(f.fine_amount_jmd) OVER (
                ORDER BY f.penalty_tier
                ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
            ), 2) AS DECIMAL(14, 2)) AS verified_three_offence_average_jmd
        FROM {fact} AS f
        JOIN {offences} AS o USING (offence_key)
        ORDER BY f.penalty_tier
        """,
    )


def resolution_metrics(connection, gold_schema: str) -> list[dict]:
    """Calculate current apprehension and resolution rates by division/category.

    The base contains one current SCD Type 2 row per person. Whether a status
    resolves a case comes from dim_person_status.is_resolved (APPREHENDED for
    wanted persons, LOCATED_SAFE for missing persons). Window totals calculate the
    division/category denominators and numerators before returning one summary
    row per division and record type.
    """
    fact = _table(gold_schema, "fact_person_status_history")
    statuses = _table(gold_schema, "dim_person_status")
    divisions = _table(gold_schema, "dim_division")

    return _query_rows(
        connection,
        f"""
        WITH current_cases AS (
            SELECT
                coalesce(d.division, '(Unassigned)') AS division,
                s.record_type,
                s.status AS current_status,
                CASE WHEN s.record_type = 'WANTED' AND s.is_resolved THEN 1 ELSE 0 END AS is_apprehended,
                CASE WHEN s.is_resolved THEN 1 ELSE 0 END AS is_resolved
            FROM {fact} AS f
            JOIN {statuses} AS s USING (person_status_key)
            LEFT JOIN {divisions} AS d USING (division_key)
            WHERE f.is_current
        ),
        partition_totals AS (
            SELECT
                division,
                record_type,
                count(*) OVER (
                    PARTITION BY division, record_type
                ) AS total_people,
                sum(is_apprehended) OVER (
                    PARTITION BY division, record_type
                ) AS apprehended_people,
                sum(is_resolved) OVER (
                    PARTITION BY division, record_type
                ) AS resolved_people
            FROM current_cases
        )
        SELECT DISTINCT
            division,
            record_type,
            total_people,
            apprehended_people,
            resolved_people,
            CASE
                WHEN record_type <> 'WANTED' OR total_people = 0 THEN NULL
                ELSE round(apprehended_people * 100.0 / total_people, 2)
            END AS apprehension_pct,
            CASE
                WHEN total_people = 0 THEN NULL
                ELSE round(resolved_people * 100.0 / total_people, 2)
            END AS resolution_pct
        FROM partition_totals
        ORDER BY division, record_type
        """,
    )


def run_analytics(database, group: str) -> dict:
    """Run all Gold analytics against the group's DuckDB warehouse."""
    database = Path(database)
    if not database.is_file():
        raise ValueError(f"Database not found: {database}; build Gold first.")

    gold_schema = layer_schema(group, "gold")

    try:
        with duckdb.connect(str(database), read_only=True) as connection:
            return {
                "schema": gold_schema,
                "crime_rankings": crime_rankings(connection, gold_schema),
                "fine_trends": fine_trends(connection, gold_schema),
                "resolution_metrics": resolution_metrics(connection, gold_schema),
            }
    except duckdb.Error as exc:
        raise ValueError(f"Gold analytics failed: {exc}") from exc

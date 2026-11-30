"""Gold analytics for crime rankings, fine tiers, and case resolution."""

from pathlib import Path

import duckdb

from primal.db import layer_schema, quote

# These statuses represent a resolved case for each person category.
# Keep this definition consistent with the group's documentation and UI labels.
RESOLVED_STATUSES = {
    "WANTED": ("APPREHENDED",),
    "MISSING": ("LOCATED_SAFE",),
}


def _status_match(record_type, statuses):
    """SQL predicate for one register and its resolved statuses."""
    listed = ", ".join(repr(status) for status in statuses)
    return f"(record_type = '{record_type}' AND upper(current_status) IN ({listed}))"


APPREHENDED_SQL = _status_match("WANTED", RESOLVED_STATUSES["WANTED"])
RESOLVED_SQL = " OR ".join(_status_match(kind, statuses) for kind, statuses in RESOLVED_STATUSES.items())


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

    return _query_rows(
        connection,
        f"""
        WITH annual AS (
            SELECT
                division,
                year,
                crime_category,
                incident_count
            FROM {fact}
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

    return _query_rows(
        connection,
        f"""
        SELECT
            penalty_tier,
            offence_code,
            description,
            fine_amount_jmd,
            demerit_points,
            cumulative_fines_jmd,
            three_offence_average_jmd,
            sum(fine_amount_jmd) OVER (
                ORDER BY penalty_tier
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS verified_running_total_jmd,
            avg(fine_amount_jmd) OVER (
                ORDER BY penalty_tier
                ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
            ) AS verified_three_offence_average_jmd
        FROM {fact}
        ORDER BY penalty_tier
        """,
    )


def resolution_metrics(connection, gold_schema: str) -> list[dict]:
    """Calculate current apprehension and resolution rates by division/category.

    The base contains one current SCD Type 2 row per person. A wanted case is
    apprehended when its status is APPREHENDED. A missing-person case is
    resolved when its status is LOCATED_SAFE. Window totals calculate the
    division/category denominators and numerators before returning one summary
    row per division and record type.
    """
    fact = _table(gold_schema, "fact_person_status_history")

    return _query_rows(
        connection,
        f"""
        WITH current_cases AS (
            SELECT
                coalesce(division, '(Unassigned)') AS division,
                record_type,
                upper(current_status) AS current_status,
                CASE WHEN {APPREHENDED_SQL} THEN 1 ELSE 0 END AS is_apprehended,
                CASE WHEN {RESOLVED_SQL} THEN 1 ELSE 0 END AS is_resolved
            FROM {fact}
            WHERE is_current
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
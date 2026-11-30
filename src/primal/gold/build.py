"""Building the Group 01 Gold star schema from the Silver layer."""

import re
from pathlib import Path

import duckdb

from primal.db import layer_schema, quote

# The Silver inputs used by the Gold model.
Silver_Tables = (
    "s_division_crime_stats",
    "s_division_crime_totals",
    "s_traffic_fines",
    "s_person_history",
)

# Gold outputs.
# The dimension tables provide labels and context for analysis.
Gold_Tables = (
    "dim_division",
    "dim_crime_category",
    "dim_offence",
    "dim_person_status",
    "fact_crime_category",
    "fact_divisional_crime",
    "fact_fine_tier",
    "fact_person_status_history"
)


def _table(schema: str, name:str) -> str:
    # Returns a safely quoted schema-qualified table name.
    return f"{quote(schema)}.{quote(name)}"


def _require_tables(connection, schema: str, names: tuple[str, ...]) -> None:
    # Fail early with a useful message if a required Silver table is missing.
    for name in names:
        found = connection.execute(
            """
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = ? AND table_name = ?
            """,
            [schema, name],
        ).fetchone()
        if not found:
            raise ValueError(
                f"Required Silver table {schema}.{name} was not found. "
                "Build the Silver layer before building Gold."
            )


def _safe_measure_name(category:str, year: int) -> str:
    # A stable SQL column name is created.
    normalized = re.sub(r"[^a-z0-9]+", "_", category.lower()).strip("_")
    if not normalized:
        raise ValueError(f"Cannot make a Gold measure name from category {category!r}.")
    return f"{normalized}_{year}"


def _crime_measure_columns(connection, silver_schema: str) -> list[tuple[str, str, int]]:
    # Available crime categories to be discovered along with the years for the wide crime fact.
    source = _table(silver_schema, "s_division_crime_stats")
    rows = connection.execute(
        f"""
        SELECT DISTINCT crime_category, year
        FROM {source}
        WHERE crime_category IS NOT NULL AND year IS NOT NULL
        ORDER BY year, crime_category
        """
    ).fetchall()

    measures = []
    used_names = set()
    for category, year in rows:
        column_name = _safe_measure_name(category, year)
        if column_name in used_names:
            raise ValueError(
                f"Multiple Silver categories map to the Gold column {column_name!r}."
            )
        used_names.add(column_name)
        measures.append((column_name, category, int(year)))

    # The supplied validation query refers to this measure by name.
    if ("murder_2026", "murder", 2026) not in measures:
        raise ValueError(
            "Silver crime data must contain category 'murder' for year 2026 "
            "to build the required murder_2026 validation column."
        )
    return measures


def _build_dimensions(connection, silver_schema: str, gold_schema: str) -> None:
    # Creates reusable dimensions from the distinct Silver business values.
    crime = _table(silver_schema, "s_division_crime_stats")
    fines = _table(silver_schema, "s_traffic_fines")
    people = _table(silver_schema, "s_person_history")

    dim_division = _table(gold_schema, "dim_division")
    dim_category = _table(gold_schema, "dim_crime_category")
    dim_offence = _table(gold_schema, "dim_offence")
    dim_status = _table(gold_schema, "dim_person_status")

    # Surrogate keys are assigned in sorted business-key order.
    # Rebuilding the same Silver snapshot therefore produces the same keys.
    connection.execute(
        f"""
        CREATE OR REPLACE TABLE {dim_division} AS
        SELECT
            (row_number() OVER (ORDER BY division))::BIGINT AS division_key,
            division
        FROM (
            SELECT DISTINCT division
            FROM (
                SELECT division FROM {crime}
                UNION
                SELECT division FROM {people}
            ) AS sourced
            WHERE division IS NOT NULL
        ) AS divisions
        ORDER BY division
        """
    )

    connection.execute(
        f"""
        CREATE OR REPLACE TABLE {dim_category} AS
        SELECT
            (row_number() OVER (ORDER BY crime_category))::BIGINT AS crime_category_key,
            crime_category
        FROM (
            SELECT DISTINCT crime_category
            FROM {crime}
            WHERE crime_category IS NOT NULL
        ) AS categories
        ORDER BY crime_category
        """
    )

    connection.execute(f"""
        CREATE OR REPLACE TABLE {dim_offence} AS
        SELECT
            row_number() OVER (ORDER BY offence_code)::BIGINT AS offence_key,
            offence_code,
            description,
            fine_amount_jmd,
            demerit_points,
            is_mca,
            section_of_rta
        FROM {fines}
        ORDER BY offence_code
        """
    )

    # The dimension keeps the person register type and status together
    # so executives can filter history by category and outcome.
    connection.execute(f"""
        CREATE OR REPLACE TABLE {dim_status} AS
        SELECT
            (row_number() OVER (ORDER BY record_type, current_status))::BIGINT AS person_status_key,
            record_type,
            current_status
        FROM (
            SELECT DISTINCT record_type, current_status
            FROM {people}
            WHERE record_type IS NOT NULL AND current_status IS NOT NULL
        ) AS statuses
        ORDER BY record_type, current_status
        """
    )


def _build_crime_facts(connection, silver_schema: str, gold_schema: str) -> None:
    # Create long-form category facts and a division-year wide fact.
    crime = _table(silver_schema, "s_division_crime_stats")
    totals = _table(silver_schema, "s_division_crime_totals")
    dim_division = _table(gold_schema, "dim_division")
    dim_category = _table(gold_schema, "dim_crime_category")

    fact_long = _table(gold_schema, "fact_crime_category")
    fact_wide = _table(gold_schema, "fact_divisional_crime")

    connection.execute(f"""
        CREATE OR REPLACE TABLE {fact_long} AS
        SELECT
            d.division_key,
            c.crime_category_key,
            s.division,
            s.year,
            s.crime_category,
            s.incident_count
        FROM {crime} AS s
        JOIN {dim_division} AS d USING (division)
        JOIN {dim_category} AS c USING (crime_category)
        ORDER BY s.division, s.year, s.crime_category
    """)

    # Each available category/year pair is pivoted into a measure column.
    # murder_2026 is required for the validation query. A category_year measure is
    # non-zero only on rows for that year, so filter year when reading one measure.
    measures = _crime_measure_columns(connection, silver_schema)
    select_measures = ",\n            ".join(
        "sum(CASE WHEN s.crime_category = "
        + repr(category)
        + f" AND s.year = {year} THEN s.incident_count ELSE 0 END) AS {quote(column)}"
        for column, category, year in measures
    )

    connection.execute(f"""
        CREATE OR REPLACE TABLE {fact_wide} AS
        SELECT
            d.division_key,
            s.division,
            s.year,
            {select_measures},
            t.grand_total,
            t.reported_pct_change
        FROM {crime} AS s
        JOIN {dim_division} AS d USING (division)
        LEFT JOIN {totals} AS t USING (division, year)
        GROUP BY
            d.division_key,
            s.division,
            s.year,
            t.grand_total,
            t.reported_pct_change
        ORDER BY s.division, s.year
        """
    )


def _build_fine_fact(connection, silver_schema: str, gold_schema: str) -> None:
    # Create one fine-schedule row per offence, ordered by penalty tier.
    dim_offence = _table(gold_schema, "dim_offence")
    fact = _table(gold_schema, "fact_fine_tier")

    connection.execute(f"""
    CREATE OR REPLACE TABLE {fact} AS
    SELECT
        offence_key,
        offence_code,
        description,
        fine_amount_jmd,
        demerit_points,
        is_mca,
        section_of_rta,
        row_number() OVER penalty_order AS penalty_tier,

        -- Accumulates fines from the lowest to highest ordered penalty tier.
        sum(fine_amount_jmd) OVER (
            ORDER BY fine_amount_jmd, demerit_points, offence_code
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS cumulative_fines_jmd,

        -- Average this offence and the two preceding tiers (up to 3 rows).
        avg(fine_amount_jmd) OVER (
            ORDER BY fine_amount_jmd, demerit_points, offence_code
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS three_offence_average_jmd
    FROM {dim_offence}
    WINDOW penalty_order AS (
        ORDER BY fine_amount_jmd, demerit_points, offence_code
    )
    ORDER BY fine_amount_jmd, demerit_points, offence_code
    """
)


def _build_person_fact(connection, silver_schema: str, gold_schema: str) -> None:
    # Create one fact row per SCD Type 2 person-history version.
    people = _table(silver_schema, "s_person_history")
    dim_division = _table(gold_schema, "dim_division")
    dim_status = _table(gold_schema, "dim_person_status")
    fact = _table(gold_schema, "fact_person_status_history")

    connection.execute(f"""
    CREATE OR REPLACE TABLE {fact} AS
    SELECT
        p.person_key,
        p.person_id,
        p.record_type,
        p.person_name,
        p.person_name_key,
        p.offence,
        p.gender,
        p.age,
        d.division_key,
        p.division,
        s.person_status_key,
        p.current_status,
        p.valid_from,
        p.valid_to,
        p.is_current,
        p.version,
        p.change_type,
        p.change_event_id
    FROM {people} AS p
    LEFT JOIN {dim_division} AS d USING (division)
    LEFT JOIN {dim_status} AS s
        ON p.record_type = s.record_type
        AND p.current_status = s.current_status
    ORDER BY p.record_type, p.person_id, p.valid_from
    """
)


def _row_counts(connection, gold_schema: str) -> list[dict]:
    # Return table row counts for the CLI build summary.
    results = []
    for name in Gold_Tables:
        count = connection.execute(
            f"SELECT count(*) FROM {_table(gold_schema, name)}"
        ).fetchone()[0]
        results.append({"table": name, "rows": count})
    return results


def build(database, group: str) -> dict:
    """Build all Gold dimensions and facts in a single transaction."""
    database = Path(database)
    if not database.is_file():
        raise ValueError(f"Database not found: {database}; build Silver first.")

    silver_schema = layer_schema(group, "silver")
    gold_schema = layer_schema(group, "gold")

    try:
        with duckdb.connect(str(database)) as connection:
            _require_tables(connection, silver_schema, Silver_Tables)

            connection.execute("BEGIN TRANSACTION")
            try:
                connection.execute(
                    f"CREATE SCHEMA IF NOT EXISTS {quote(gold_schema)}"
                )
                _build_dimensions(connection, silver_schema, gold_schema)
                _build_crime_facts(connection, silver_schema, gold_schema)
                _build_fine_fact(connection, silver_schema, gold_schema)
                _build_person_fact(connection, silver_schema, gold_schema)

                results = _row_counts(connection, gold_schema)
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
    except duckdb.Error as exc:
        raise ValueError(f"Gold build failed: {exc}") from exc

    return {
        "schema": gold_schema,
        "database": str(database),
        "tables": results,
    }
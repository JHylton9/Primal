"""Building the Group 01 Gold star schema from the Silver layer."""

import re
from pathlib import Path

import duckdb

from primal.db import layer_schema, quote
from primal.silver.common import run_checks
from primal.silver.crime_stats import EXCLUDED_FROM_TOTAL

SILVER_TABLES = (
    "s_division_crime_stats",
    "s_division_crime_totals",
    "s_traffic_fines",
    "s_person_history",
)

GOLD_TABLES = (
    "dim_division",
    "dim_crime_category",
    "dim_offence",
    "dim_person",
    "dim_person_status",
    "fact_crime_category",
    "fact_divisional_crime",
    "fact_fine_tier",
    "fact_person_status_history",
)

# Statuses that close a case, per register. Stored on dim_person_status.is_resolved so
# analytics, the UI and the docs share one definition.
RESOLVED_STATUSES = {
    "WANTED": ("APPREHENDED",),
    "MISSING": ("LOCATED_SAFE",),
}

# The brief's validation query (Suite C) reads this measure by name.
REQUIRED_MEASURE = "murder_2026"


def _table(schema, name):
    return f"{quote(schema)}.{quote(name)}"


def _require_tables(connection, schema, names):
    """Fail early, before writing anything, if a Silver input is missing."""
    for name in names:
        found = connection.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
            [schema, name],
        ).fetchone()
        if not found:
            raise ValueError(f"Required Silver table {schema}.{name} was not found. Run `primal silver build` first.")


def _measure_name(category, year):
    """'Break In', 2026 -> 'break_in_2026' (a safe, stable column name)."""
    normalized = re.sub(r"[^a-z0-9]+", "_", category.lower()).strip("_")
    if not normalized:
        raise ValueError(f"Cannot make a Gold measure name from category {category!r}.")
    return f"{normalized}_{year}"


def _build_dimensions(connection, silver, gold):
    crime, fines, people = (
        _table(silver, t) for t in ("s_division_crime_stats", "s_traffic_fines", "s_person_history")
    )

    # Conformed division dimension: every division named by either source.
    connection.execute(f"""
        CREATE OR REPLACE TABLE {_table(gold, "dim_division")} AS
        SELECT row_number() OVER (ORDER BY division)::BIGINT AS division_key, division
        FROM (SELECT division FROM {crime} UNION SELECT division FROM {people})
        WHERE division IS NOT NULL
        ORDER BY division
    """)

    # counts_toward_total records the Silver rule that grand_total excludes persons_injured.
    excluded = ", ".join(repr(c) for c in EXCLUDED_FROM_TOTAL)
    connection.execute(f"""
        CREATE OR REPLACE TABLE {_table(gold, "dim_crime_category")} AS
        SELECT row_number() OVER (ORDER BY crime_category)::BIGINT AS crime_category_key,
               crime_category,
               crime_category NOT IN ({excluded}) AS counts_toward_total
        FROM (SELECT DISTINCT crime_category FROM {crime} WHERE crime_category IS NOT NULL)
        ORDER BY crime_category
    """)

    # Descriptive offence attributes only; amounts and points are measures (fact_fine_tier).
    connection.execute(f"""
        CREATE OR REPLACE TABLE {_table(gold, "dim_offence")} AS
        SELECT row_number() OVER (ORDER BY offence_code)::BIGINT AS offence_key,
               offence_code, description, section_of_rta, is_mca
        FROM {fines}
        ORDER BY offence_code
    """)

    # One row per person with their latest attributes. The full version history lives
    # in fact_person_status_history, which references this table.
    connection.execute(f"""
        CREATE OR REPLACE TABLE {_table(gold, "dim_person")} AS
        SELECT row_number() OVER (ORDER BY record_type, person_id)::BIGINT AS person_dim_key,
               person_key, person_id, record_type, person_name, person_name_key, gender, age, offence
        FROM {people}
        WHERE is_current
        ORDER BY record_type, person_id
    """)

    resolved = " OR ".join(
        f"(record_type = '{kind}' AND status IN ({', '.join(repr(s) for s in statuses)}))"
        for kind, statuses in RESOLVED_STATUSES.items()
    )
    connection.execute(f"""
        CREATE OR REPLACE TABLE {_table(gold, "dim_person_status")} AS
        SELECT row_number() OVER (ORDER BY record_type, status)::BIGINT AS person_status_key,
               record_type, status, ({resolved}) AS is_resolved
        FROM (SELECT DISTINCT record_type, current_status AS status FROM {people}
              WHERE record_type IS NOT NULL AND current_status IS NOT NULL)
        ORDER BY record_type, status
    """)


def _build_crime_facts(connection, silver, gold):
    crime, totals = _table(silver, "s_division_crime_stats"), _table(silver, "s_division_crime_totals")
    dim_division, dim_category = _table(gold, "dim_division"), _table(gold, "dim_crime_category")

    # Grain: division x year x crime category. Keys and the measure only.
    connection.execute(f"""
        CREATE OR REPLACE TABLE {_table(gold, "fact_crime_category")} AS
        SELECT d.division_key, c.crime_category_key, s.year, s.incident_count
        FROM {crime} AS s
        JOIN {dim_division} AS d USING (division)
        JOIN {dim_category} AS c USING (crime_category)
        ORDER BY d.division_key, s.year, c.crime_category_key
    """)

    # Grain: ONE ROW PER DIVISION. Each category-year becomes its own column, so
    # `SELECT division, murder_2026 FROM fact_divisional_crime` needs no year filter.
    # A missing value is NULL (unknown), never 0 (which would claim "no incidents").
    pairs = connection.execute(
        f"SELECT DISTINCT crime_category, year FROM {crime} ORDER BY year, crime_category"
    ).fetchall()
    years = sorted({year for _, year in pairs})
    names = [_measure_name(category, year) for category, year in pairs]
    if len(set(names)) != len(names):
        raise ValueError("Two Silver crime categories map to the same Gold column name.")
    if REQUIRED_MEASURE not in names:
        raise ValueError(f"Silver crime data has no murder count for 2026; {REQUIRED_MEASURE} cannot be built.")

    measures = [
        f"max(s.incident_count) FILTER (WHERE s.crime_category = {category!r} AND s.year = {year}) AS {quote(name)}"
        for (category, year), name in zip(pairs, names, strict=True)
    ]
    totals_by_year = [
        f"(SELECT t.grand_total FROM {totals} AS t WHERE t.division = s.division AND t.year = {year})"
        f" AS {quote(f'grand_total_{year}')}"
        for year in years
    ]
    connection.execute(f"""
        CREATE OR REPLACE TABLE {_table(gold, "fact_divisional_crime")} AS
        SELECT d.division_key, s.division,
               {", ".join(measures)},
               {", ".join(totals_by_year)},
               (SELECT t.reported_pct_change FROM {totals} AS t
                WHERE t.division = s.division AND t.year = {years[-1]}) AS reported_pct_change_{years[-1]}
        FROM {crime} AS s
        JOIN {dim_division} AS d USING (division)
        GROUP BY d.division_key, s.division
        ORDER BY s.division
    """)


def _build_fine_fact(connection, silver, gold):
    # Grain: one row per offence, in penalty-tier order (fine amount, then points, then code).
    connection.execute(f"""
        CREATE OR REPLACE TABLE {_table(gold, "fact_fine_tier")} AS
        SELECT o.offence_key,
               row_number() OVER penalty AS penalty_tier,
               f.fine_amount_jmd,
               f.demerit_points,
               -- Running total from the lowest tier up to this one.
               sum(f.fine_amount_jmd) OVER (
                   penalty ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
               ) AS cumulative_fines_jmd,
               -- This offence and up to two preceding tiers (a 3-offence moving average).
               CAST(round(avg(f.fine_amount_jmd) OVER (
                   penalty ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
               ), 2) AS DECIMAL(14, 2)) AS three_offence_average_jmd
        FROM {_table(silver, "s_traffic_fines")} AS f
        JOIN {_table(gold, "dim_offence")} AS o USING (offence_code)
        WINDOW penalty AS (ORDER BY f.fine_amount_jmd, f.demerit_points, f.offence_code)
        ORDER BY penalty_tier
    """)


def _build_person_fact(connection, silver, gold):
    # Grain: one row per SCD Type 2 version of a person (from s_person_history).
    connection.execute(f"""
        CREATE OR REPLACE TABLE {_table(gold, "fact_person_status_history")} AS
        SELECT p.person_dim_key, d.division_key, s.person_status_key,
               h.version, h.valid_from, h.valid_to, h.is_current, h.change_type, h.change_event_id,
               -- Time spent in this status; NULL while the version is still open.
               CAST(round(date_diff('second', h.valid_from, h.valid_to) / 86400.0, 2) AS DECIMAL(10, 2))
                 AS days_in_status
        FROM {_table(silver, "s_person_history")} AS h
        JOIN {_table(gold, "dim_person")} AS p USING (person_key)
        JOIN {_table(gold, "dim_person_status")} AS s
          ON s.record_type = h.record_type AND s.status = h.current_status
        LEFT JOIN {_table(gold, "dim_division")} AS d USING (division)
        ORDER BY p.person_dim_key, h.valid_from
    """)


def _quality_checks(connection, silver, gold):
    t = lambda name: _table(gold, name)  # noqa: E731
    return run_checks(
        connection,
        {
            # Referential integrity: every fact key resolves to a dimension row.
            "orphan_crime_keys": f"""SELECT count(*) FROM {t("fact_crime_category")} f
            WHERE f.division_key NOT IN (SELECT division_key FROM {t("dim_division")})
               OR f.crime_category_key NOT IN (SELECT crime_category_key FROM {t("dim_crime_category")})""",
            "orphan_person_keys": f"""SELECT count(*) FROM {t("fact_person_status_history")} f
            WHERE f.person_dim_key NOT IN (SELECT person_dim_key FROM {t("dim_person")})
               OR f.person_status_key NOT IN (SELECT person_status_key FROM {t("dim_person_status")})""",
            # Nothing lost between Silver and Gold.
            "crime_rows_lost": f"""SELECT (SELECT count(*) FROM {_table(silver, "s_division_crime_stats")})
            - (SELECT count(*) FROM {t("fact_crime_category")})""",
            "person_versions_lost": f"""SELECT (SELECT count(*) FROM {_table(silver, "s_person_history")})
            - (SELECT count(*) FROM {t("fact_person_status_history")})""",
            "fines_lost": f"""SELECT (SELECT count(*) FROM {_table(silver, "s_traffic_fines")})
            - (SELECT count(*) FROM {t("fact_fine_tier")})""",
            # Grain checks.
            "divisional_crime_not_one_row_per_division": f"""SELECT count(*) - count(DISTINCT division)
            FROM {t("fact_divisional_crime")}""",
            "persons_without_one_current_version": f"""SELECT count(*) FROM (
            SELECT person_dim_key FROM {t("fact_person_status_history")}
            GROUP BY 1 HAVING count(*) FILTER (WHERE is_current) <> 1)""",
            # Measures agree: counted categories add up to the Silver grand total.
            "grand_total_mismatch": f"""SELECT count(*) FROM (
            SELECT f.division_key, f.year, sum(f.incident_count) AS summed
            FROM {t("fact_crime_category")} f JOIN {t("dim_crime_category")} c USING (crime_category_key)
            WHERE c.counts_toward_total GROUP BY ALL) s
            JOIN {t("dim_division")} d USING (division_key)
            JOIN {_table(silver, "s_division_crime_totals")} x ON x.division = d.division AND x.year = s.year
            WHERE x.grand_total <> s.summed""",
        },
    )


def build(database, group):
    """Rebuild every Gold table from Silver in one transaction."""
    database = Path(database)
    if not database.is_file():
        raise ValueError(f"Database not found: {database}; run the Bronze and Silver builds first.")
    silver, gold = layer_schema(group, "silver"), layer_schema(group, "gold")
    try:
        with duckdb.connect(str(database)) as connection:
            _require_tables(connection, silver, SILVER_TABLES)
            connection.execute("BEGIN TRANSACTION")
            try:
                connection.execute(f"CREATE SCHEMA IF NOT EXISTS {quote(gold)}")
                _build_dimensions(connection, silver, gold)
                _build_crime_facts(connection, silver, gold)
                _build_fine_fact(connection, silver, gold)
                _build_person_fact(connection, silver, gold)
                checks = _quality_checks(connection, silver, gold)
                failures = [f"{name} ({n})" for name, n in checks.items() if n]
                if failures:
                    raise ValueError("Gold quality checks failed: " + ", ".join(failures))
                tables = []
                for name in GOLD_TABLES:
                    row_count = connection.execute(
                        f"SELECT count(*) FROM {_table(gold, name)}"
                    ).fetchone()
                    if row_count is None:
                        raise RuntimeError(f"Gold row count query returned no result for {gold}.{name}.")
                    tables.append({"table": name, "rows": row_count[0]})
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
    except duckdb.Error as exc:
        raise ValueError(f"Gold build failed: {exc}") from exc
    return {"schema": gold, "database": str(database), "tables": tables, "checks": checks}
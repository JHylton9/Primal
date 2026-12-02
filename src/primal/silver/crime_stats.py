"""Unnest the nested divisional crime JSON into relational Silver tables.

s_division_crime_stats   one row per division x year x crime category (long format)
s_division_crime_totals  one row per division x year: reported grand total and % change

Long format means a new crime category arrives as new rows, not a schema change.
Gold pivots it wide (e.g. murder_2026) for the star schema.
"""

from primal.db import quote
from primal.silver.common import latest_snapshot, run_checks

SOURCE = "b_division_crime_stats"
STATS_TABLE = "s_division_crime_stats"
TOTALS_TABLE = "s_division_crime_totals"

# Source rule observed in all 16 division-years: grand_total excludes persons_injured,
# because injured persons are victims of shootings, not separate incidents.
EXCLUDED_FROM_TOTAL = ("persons_injured",)
YEAR_KEY = r"^stats_([0-9]{4})$"
KNOWN_KEYS = ("division", "pct_change_total")


def build(connection, bronze, silver):
    src = latest_snapshot(connection, bronze, SOURCE)
    not_array = connection.execute(f"SELECT count(*) FROM {src} WHERE json_type(raw_document) <> 'ARRAY'").fetchone()[0]
    if not_array:
        raise ValueError(f"{SOURCE}: expected a top-level JSON array of divisions.")

    # Level 1: document -> one row per division object.
    connection.execute(f"""
        CREATE OR REPLACE TEMP TABLE _crime_divisions AS
        SELECT clean_text(d ->> 'division') AS division, d ->> 'pct_change_total' AS raw_pct, d,
               source_filename, ingested_at
        FROM (SELECT unnest(CAST(raw_document AS JSON[])) AS d, source_filename, ingested_at FROM {src})
    """)
    # Level 2 and 3: division -> stats_YYYY blocks -> category counts.
    connection.execute(f"""
        CREATE OR REPLACE TEMP TABLE _crime_long AS
        WITH year_blocks AS (
          SELECT division, CAST(regexp_extract(k, '{YEAR_KEY}', 1) AS INTEGER) AS year,
                 json_extract(d, '$."' || k || '"') AS stats, source_filename, ingested_at
          FROM (SELECT *, unnest(json_keys(d)) AS k FROM _crime_divisions)
          WHERE regexp_matches(k, '{YEAR_KEY}')
        )
        SELECT division, year, normalize_category(cat) AS crime_category,
               json_extract_string(stats, '$."' || cat || '"') AS raw_count, source_filename, ingested_at
        FROM (SELECT *, unnest(json_keys(stats)) AS cat FROM year_blocks)
    """)

    stats, totals = f"{quote(silver)}.{quote(STATS_TABLE)}", f"{quote(silver)}.{quote(TOTALS_TABLE)}"
    connection.execute(f"""
        CREATE OR REPLACE TABLE {stats} AS
        SELECT division, year, crime_category, CAST(parse_int(raw_count) AS INTEGER) AS incident_count,
               source_filename, ingested_at
        FROM _crime_long WHERE crime_category <> 'grand_total'
        ORDER BY division, year, crime_category
    """)
    connection.execute(f"""
        CREATE OR REPLACE TABLE {totals} AS
        SELECT t.division, t.year, CAST(parse_int(t.raw_count) AS INTEGER) AS grand_total,
               -- % change compares the division's two stats years, so it belongs to the later one.
               CASE WHEN t.year = max(t.year) OVER (PARTITION BY t.division) THEN parse_pct(d.raw_pct) END
                 AS reported_pct_change,
               t.source_filename, t.ingested_at
        FROM _crime_long t JOIN _crime_divisions d USING (division)
        WHERE t.crime_category = 'grand_total'
        ORDER BY t.division, t.year
    """)

    excluded = ", ".join(repr(c) for c in EXCLUDED_FROM_TOTAL)
    known = ", ".join(repr(k) for k in KNOWN_KEYS)
    checks = run_checks(
        connection,
        {
            "unexpected_json_keys": f"""SELECT count(*) FROM (SELECT unnest(json_keys(d)) AS k FROM _crime_divisions)
            WHERE k NOT IN ({known}) AND NOT regexp_matches(k, '{YEAR_KEY}')""",
            "missing_division_name": "SELECT count(*) FROM _crime_divisions WHERE division IS NULL",
            "duplicate_divisions": "SELECT count(*) - count(DISTINCT division) FROM _crime_divisions",
            "unparseable_counts": """SELECT count(*) FROM _crime_long
            WHERE raw_count IS NULL OR parse_int(raw_count) IS NULL OR parse_int(raw_count) < 0""",
            "incomplete_category_sets": f"""SELECT count(*) FROM (
            SELECT division, year, count(*) AS n FROM {stats} GROUP BY ALL)
            WHERE n <> (SELECT count(DISTINCT crime_category) FROM {stats})""",
            "missing_grand_total": f"""SELECT count(*) FROM (SELECT DISTINCT division, year FROM {stats}) s
            ANTI JOIN {totals} t USING (division, year)""",
            "grand_total_mismatch": f"""SELECT count(*) FROM {totals} t JOIN (
              SELECT division, year, sum(incident_count) AS summed FROM {stats}
              WHERE crime_category NOT IN ({excluded}) GROUP BY ALL) s USING (division, year)
            WHERE t.grand_total <> s.summed""",
            "unparseable_pct_change": """SELECT count(*) FROM _crime_divisions
            WHERE clean_text(raw_pct) IS NOT NULL AND parse_pct(raw_pct) IS NULL""",
            "pct_change_mismatch": f"""SELECT count(*) FROM (
              SELECT reported_pct_change AS reported,
                     round((grand_total - lag(grand_total) OVER w) * 100.0 / lag(grand_total) OVER w, 1) AS computed
              FROM {totals} WINDOW w AS (PARTITION BY division ORDER BY year))
            WHERE reported IS NOT NULL AND computed IS NOT NULL
              AND abs(reported - computed) > 0.05  -- source rounds to 1 dp""",
        },
    )
    connection.execute("DROP TABLE _crime_long")
    connection.execute("DROP TABLE _crime_divisions")
    count = lambda t: connection.execute(f"SELECT count(*) FROM {t}").fetchone()[0]  # noqa: E731
    return [
        {"table": STATS_TABLE, "rows": count(stats), "checks": checks},
        {"table": TOTALS_TABLE, "rows": count(totals), "checks": {}},
    ]

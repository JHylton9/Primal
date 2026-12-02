"""s_traffic_fines: typed, de-duplicated Road Traffic Act fine schedule."""

from primal.db import quote
from primal.silver.common import latest_snapshot, resolve_columns, run_checks

SOURCE = "b_traffic_fines"
TABLE = "s_traffic_fines"

# Silver column -> (Bronze header, parsing macro). Headers are matched loosely by name.
COLUMNS = {
    "offence_code": ("cons_num", "parse_int"),
    "description": ("description", "clean_text"),
    "fine_amount_jmd": ("fine_amount", "parse_money"),
    "demerit_points": ("points", "parse_int"),
    "is_mca": ("mca", "parse_flag"),
    "section_of_rta": ("section_of_rta", "clean_text"),
}
TYPES = {"offence_code": "INTEGER", "demerit_points": "INTEGER"}


def build(connection, bronze, silver):
    src = latest_snapshot(connection, bronze, SOURCE)
    raw = resolve_columns(connection, bronze, SOURCE, [header for header, _ in COLUMNS.values()])
    typed = ",\n            ".join(
        f"CAST({macro}({raw[header]}) AS {TYPES[col]}) AS {col}" if col in TYPES else f"{macro}({raw[header]}) AS {col}"
        for col, (header, macro) in COLUMNS.items()
    )
    business = " AND ".join(f"{col} IS NULL" for col in COLUMNS)
    target = f"{quote(silver)}.{quote(TABLE)}"
    connection.execute(f"""
        CREATE OR REPLACE TABLE {target} AS
        WITH typed AS (
          SELECT {typed}, source_filename, ingested_at
          FROM {src}
        )
        SELECT DISTINCT * FROM typed
        WHERE NOT ({business})          -- phantom rows: every business column empty
        ORDER BY offence_code
    """)

    # A value that is present but fails to parse is a defect, never a silent NULL.
    unparseable = " OR ".join(
        f"(clean_text({raw[header]}) IS NOT NULL AND {macro}({raw[header]}) IS NULL)"
        for header, macro in COLUMNS.values()
        if macro != "clean_text"
    )
    checks = run_checks(
        connection,
        {
            "unparseable_values": f"SELECT count(*) FROM {src} WHERE {unparseable}",
            "missing_offence_code": f"SELECT count(*) FROM {target} WHERE offence_code IS NULL",
            "conflicting_duplicate_codes": f"SELECT count(*) - count(DISTINCT offence_code) FROM {target}",
            "negative_amounts_or_points": (
                f"SELECT count(*) FROM {target} WHERE fine_amount_jmd < 0 OR demerit_points < 0"
            ),
            "missing_fine_amount": f"SELECT count(*) FROM {target} WHERE fine_amount_jmd IS NULL",
        },
    )
    source_rows = connection.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    phantom = connection.execute(
        f"SELECT count(*) FROM {src} WHERE "
        + " AND ".join(f"clean_text({raw[h]}) IS NULL" for h, _ in COLUMNS.values())
    ).fetchone()[0]
    rows = connection.execute(f"SELECT count(*) FROM {target}").fetchone()[0]
    return [
        {
            "table": TABLE,
            "source_rows": source_rows,
            "rows": rows,
            "dropped": {"phantom_rows": phantom, "exact_duplicates": source_rows - phantom - rows},
            "checks": checks,
        }
    ]

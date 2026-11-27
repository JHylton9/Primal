"""Reusable cleansing rules, registered as DuckDB SQL macros.

Every Silver table cleans values through these macros, so each rule (what counts as
null, how currency is parsed) is defined exactly once. Parsers return NULL for values
they cannot interpret; callers pair them with an "unparseable" quality check so a bad
value fails the build instead of silently becoming NULL.
"""

# Placeholder strings that mean "no value". 'NONE' is deliberately excluded: it is a
# meaningful CDC status (previous_status = 'NONE' marks a brand-new person).
NULL_TOKENS = ("", "NULL", "N/A", "NA", "-")

MACROS = {
    # Trim (including tabs/CR), collapse internal whitespace, map null tokens to NULL.
    "clean_text": (
        "(x)",
        "CASE WHEN upper(regexp_replace(regexp_replace(CAST(x AS VARCHAR), '^\\s+|\\s+$', '', 'g'), '\\s+', ' ', 'g'))"
        f" IN ({', '.join(repr(t) for t in NULL_TOKENS)}) THEN NULL"
        " ELSE regexp_replace(regexp_replace(CAST(x AS VARCHAR), '^\\s+|\\s+$', '', 'g'), '\\s+', ' ', 'g') END",
    ),
    # Whole numbers only ('1,000' -> 1000). Rejects '1.5' rather than letting a cast round it.
    "parse_int": (
        "(x)",
        "CASE WHEN regexp_full_match(replace(clean_text(x), ',', ''), '[+-]?[0-9]+')"
        " THEN TRY_CAST(replace(clean_text(x), ',', '') AS BIGINT) END",
    ),
    # Currency: strips a leading JMD / J$ / $ marker, thousands separators and spaces.
    # DECIMAL, not DOUBLE: money must sum exactly in Gold's running totals.
    "parse_money": (
        "(x)",
        "CASE WHEN regexp_full_match(upper(clean_text(x)), '[+-]?\\s*(JMD|J\\$|\\$)?\\s*[0-9][0-9,]*(\\.[0-9]{1,2})?')"
        " THEN TRY_CAST(regexp_replace(upper(clean_text(x)), 'JMD|J\\$|[$,\\s]', '', 'g') AS DECIMAL(14, 2)) END",
    ),
    # Y/N style flags.
    "parse_flag": (
        "(x)",
        "CASE WHEN upper(clean_text(x)) IN ('Y', 'YES', 'TRUE', 'T', '1') THEN TRUE"
        " WHEN upper(clean_text(x)) IN ('N', 'NO', 'FALSE', 'F', '0') THEN FALSE END",
    ),
    # 'Persons Injured ' -> 'persons_injured': stable snake_case keys for categories.
    "normalize_category": (
        "(x)",
        "trim(regexp_replace(lower(clean_text(x)), '[^a-z0-9]+', '_', 'g'), '_')",
    ),
    # '-24.5%' -> -24.5 (percentage points, not a fraction).
    "parse_pct": (
        "(x)",
        "CASE WHEN regexp_full_match(clean_text(x), '[+-]?[0-9]+(\\.[0-9]+)?\\s*%?')"
        " THEN TRY_CAST(regexp_replace(clean_text(x), '[%\\s+]', '', 'g') AS DECIMAL(7, 2)) END",
    ),
}


def register(connection):
    """Create the macros on this connection (TEMP: they vanish when it closes)."""
    for name, (params, body) in MACROS.items():  # order matters: clean_text first
        connection.execute(f"CREATE OR REPLACE TEMP MACRO {name}{params} AS {body}")

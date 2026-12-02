"""Pipeline validation: the brief's three test-query suites (section 5), run and recorded."""

from datetime import UTC, datetime
from pathlib import Path

import duckdb

from primal.db import validate_group

QUERY_C_COMPLETION = "SELECT division, murder_2026, rk, drk FROM RankedDivisions ORDER BY rk, division;"

SUITES = (
    (
        "A",
        "Bronze metadata audit verification",
        """SELECT 'b_traffic_fines' AS table_name, COUNT(*) AS row_count, MAX(ingested_at) AS
latest_ingest FROM groupXX_bronze.b_traffic_fines
UNION ALL
SELECT 'b_division_crime_stats', COUNT(*), MAX(ingested_at) FROM
groupXX_bronze.b_division_crime_stats;""",
    ),
    (
        "B",
        "Silver SCD Type 2 history and timeline integrity",
        """SELECT person_id, person_name, current_status, valid_from, valid_to, is_current
FROM groupXX_silver.s_person_history
WHERE person_name IN ('DAVE EDWARDS', 'Tiana Williams')
ORDER BY person_id, valid_from ASC;""",
    ),
    (
        "C",
        "Gold window analytics and dense rank verification",
        """WITH RankedDivisions AS (
 SELECT division, murder_2026,
 RANK() OVER (ORDER BY murder_2026 DESC) AS rk,
 DENSE_RANK() OVER (ORDER BY murder_2026 DESC) AS drk
 FROM groupXX_gold.fact_divisional_crime
)
-- Completed by Group 01: the brief's query ends after the CTE.
"""
        + QUERY_C_COMPLETION,
    ),
)


def _check_a(rows):
    failures = []
    if [r["table_name"] for r in rows] != ["b_traffic_fines", "b_division_crime_stats"]:
        failures.append("expected one row per audited Bronze table")
    failures += [f"{r['table_name']} is empty" for r in rows if not r["row_count"]]
    failures += [f"{r['table_name']} has no ingested_at" for r in rows if r["latest_ingest"] is None]
    return failures


def _check_b(rows):
    failures = []
    names = {r["person_name"] for r in rows}
    failures += [f"no history for {n}" for n in ("DAVE EDWARDS", "Tiana Williams") if n not in names]
    people = {}
    for row in rows:
        people.setdefault((row["person_id"], row["person_name"]), []).append(row)
    for (_, name), versions in people.items():
        if sum(v["is_current"] for v in versions) != 1:
            failures.append(f"{name}: expected exactly one current version")
        if versions[-1]["valid_to"] is not None or not versions[-1]["is_current"]:
            failures.append(f"{name}: latest version must be current and open-ended")
        for before, after in zip(versions, versions[1:], strict=False):
            if before["valid_to"] != after["valid_from"]:
                failures.append(f"{name}: gap or overlap at {before['valid_to']}")
    return failures


def _check_c(rows):
    failures = []
    if len({r["division"] for r in rows}) != len(rows):
        failures.append("fact_divisional_crime must have one row per division")
    if any(r["murder_2026"] is None for r in rows):
        failures.append("murder_2026 has missing values")
    values = [r["murder_2026"] for r in rows if r["murder_2026"] is not None]
    for r in rows:
        if r["murder_2026"] is None:
            continue
        if r["rk"] != 1 + sum(v > r["murder_2026"] for v in values):
            failures.append(f"{r['division']}: RANK() is wrong")
        if r["drk"] != 1 + len({v for v in values if v > r["murder_2026"]}):
            failures.append(f"{r['division']}: DENSE_RANK() is wrong")
    return failures


CHECKS = {"A": _check_a, "B": _check_b, "C": _check_c}


def _cell(value):
    if value is None:
        return "NULL"
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    return str(value).replace("|", "\\|")


def _report(group, database, results, generated):
    lines = [
        f"# {group} pipeline validation results",
        "",
        f"Generated {generated:%Y-%m-%d %H:%M} UTC by `uv run primal validate` against `{Path(database).name}`.",
        f"Overall: **{'PASS' if all(r['passed'] for r in results) else 'FAIL'}**",
        "",
    ]
    for r in results:
        lines += [f"## Suite {r['suite']} - {r['title']}", "", "```sql", r["sql"], "```", ""]
        if r["rows"]:
            columns = list(r["rows"][0])
            lines += ["| " + " | ".join(columns) + " |", "|" + " --- |" * len(columns)]
            lines += ["| " + " | ".join(_cell(row[c]) for c in columns) + " |" for row in r["rows"]]
        else:
            lines.append("_No rows returned._")
        verdict = "PASS" if r["passed"] else "FAIL: " + "; ".join(r["failures"])
        lines += ["", f"Automated checks: **{verdict}**", ""]
    return "\n".join(lines)


def validate(database, group, output=None):
    """Run Suites A-C, check their results and write a Markdown report."""
    group = validate_group(group)
    if not Path(database).is_file():
        raise ValueError(f"Database not found: {database}; run `primal run` first.")
    results = []
    try:
        with duckdb.connect(str(database), read_only=True) as connection:
            for suite, title, sql in SUITES:
                sql = sql.replace("groupXX", group)
                cursor = connection.execute(sql)
                columns = [d[0] for d in cursor.description]
                rows = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
                failures = CHECKS[suite](rows)
                results.append(
                    {
                        "suite": suite,
                        "title": title,
                        "sql": sql,
                        "rows": rows,
                        "passed": not failures,
                        "failures": failures,
                    }
                )
    except duckdb.Error as exc:
        raise ValueError(f"Validation query failed: {exc}") from exc
    output = Path(output) if output else Path("docs/validation") / f"{group}_validation_results.md"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(_report(group, database, results, datetime.now(UTC)) + "\n", encoding="utf-8")
    return {
        "passed": all(r["passed"] for r in results),
        "report": str(output),
        "suites": [
            {k: r[k] for k in ("suite", "title", "passed", "failures")} | {"rows": len(r["rows"])} for r in results
        ],
    }

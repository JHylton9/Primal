"""Full, deterministic Silver rebuild from Bronze, in one transaction.

Quality gate in, quality gate out: Bronze must pass its audit before Silver reads it,
and every Silver check must report zero violations before the rebuild commits.
On any failure the previous Silver tables are left untouched.
"""

from pathlib import Path

import duckdb

from primal import bronze
from primal.db import layer_schema, quote
from primal.silver import crime_stats, persons, sanitize, traffic_fines

STEPS = (traffic_fines, crime_stats, persons)


def build(database, group):
    bronze_schema, silver_schema = layer_schema(group, "bronze"), layer_schema(group, "silver")
    if not Path(database).is_file():
        raise ValueError(f"Database not found: {database}; run `primal bronze ingest` first.")
    if not bronze.audit(database, group)["passed"]:
        raise ValueError("Bronze audit failed; fix Bronze before building Silver (`primal bronze audit`).")
    try:
        with duckdb.connect(str(database)) as connection:
            sanitize.register(connection)
            connection.execute("BEGIN TRANSACTION")
            try:
                connection.execute(f"CREATE SCHEMA IF NOT EXISTS {quote(silver_schema)}")
                tables = [result for step in STEPS for result in step.build(connection, bronze_schema, silver_schema)]
                failures = [f"{t['table']}.{name} ({n})" for t in tables for name, n in t["checks"].items() if n]
                if failures:
                    raise ValueError("Silver quality checks failed: " + ", ".join(failures))
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
    except duckdb.Error as exc:
        raise ValueError(f"Silver build failed: {exc}") from exc
    return {"schema": silver_schema, "database": str(database), "tables": tables}

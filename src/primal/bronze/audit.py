"""Bronze lineage audit: metadata completeness and manifest reconciliation."""

from pathlib import Path

import duckdb

from primal.bronze.sources import MANIFEST_TABLE, TABLES
from primal.db import columns, layer_schema, quote


def audit(database, group):
    schema = layer_schema(group, "bronze")
    if not Path(database).is_file():
        raise ValueError(f"Database not found: {database}")
    checks = []
    try:
        with duckdb.connect(str(database), read_only=True) as connection:
            for name in TABLES:
                table = f"{quote(schema)}.{quote(name)}"
                metadata = dict(columns(connection, table))
                if metadata.get("ingested_at") != "TIMESTAMP" or metadata.get("source_filename") != "VARCHAR":
                    raise ValueError(f"Invalid audit columns: {name}")
                row = connection.execute(f"""SELECT COUNT(*), MAX(ingested_at),
                    COUNT(*) FILTER (WHERE ingested_at IS NULL OR source_filename IS NULL
                                     OR source_filename = '') FROM {table}""").fetchone()
                expected = connection.execute(
                    f"SELECT coalesce(sum(row_count),0) FROM {quote(schema)}.{MANIFEST_TABLE} WHERE table_name=?",
                    [name],
                ).fetchone()[0]
                checks.append(
                    {
                        "table_name": name,
                        "row_count": row[0],
                        "latest_ingest": row[1],
                        "missing_metadata": row[2],
                        "manifest_rows": expected,
                        "passed": row[2] == 0 and row[0] == expected,
                    }
                )
    except duckdb.Error as exc:
        raise ValueError(f"Bronze audit failed: {exc}") from exc
    return {"schema": schema, "passed": all(c["passed"] for c in checks), "tables": checks}

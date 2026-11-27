"""Helpers shared by every Silver table builder."""

import re

from primal.db import columns, quote


def latest_snapshot(connection, schema, table):
    """SQL for the most recent complete Bronze snapshot of a table.

    Bronze appends a full snapshot whenever a source file changes, so reading the whole
    table would double-count. Snapshots are complete, so the latest one is current truth.
    """
    target = f"{quote(schema)}.{quote(table)}"
    exists = connection.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?", [schema, table]
    ).fetchone()
    if not exists:
        raise ValueError(f"Bronze table {schema}.{table} not found; run `primal bronze ingest` first.")
    return f"(SELECT * FROM {target} WHERE ingested_at = (SELECT max(ingested_at) FROM {target}))"


def normalize_header(name):
    """' Fine Amount ($) ' -> 'fine_amount'. Bronze keeps headers raw; Silver matches loosely."""
    return re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")


def resolve_columns(connection, schema, table, expected):
    """Map each expected (normalized) column name to the quoted raw Bronze header."""
    raw = [name for name, _ in columns(connection, f"{quote(schema)}.{quote(table)}")]
    lookup = {}
    for name in raw:
        lookup.setdefault(normalize_header(name), []).append(name)
    resolved = {}
    for name in expected:
        matches = [m for key, ms in lookup.items() if key == name or key.startswith(name + "_") for m in ms]
        exact = lookup.get(name, [])
        chosen = exact or matches
        if len(chosen) != 1:
            found = ", ".join(repr(r) for r in raw)
            raise ValueError(f"{table}: expected exactly one column matching {name!r}; found headers {found}.")
        resolved[name] = quote(chosen[0])
    return resolved


def run_checks(connection, checks):
    """Run {name: SQL returning a violation count}; return {name: count}."""
    return {name: connection.execute(sql).fetchone()[0] for name, sql in checks.items()}

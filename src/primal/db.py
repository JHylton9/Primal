"""DuckDB helpers shared by every layer (naming rules, identifier quoting, introspection)."""

import re

LAYERS = ("bronze", "silver", "gold")


def quote(identifier):
    """Quote a SQL identifier so unusual source headers survive unchanged."""
    return '"' + identifier.replace('"', '""') + '"'


def validate_group(group):
    """Enforce the brief's groupXX identifier (Schema Rules 1-4)."""
    if not re.fullmatch(r"group[0-9]{2,}", group):
        raise ValueError("Group identifier must be 'group' followed by at least two digits.")
    return group


def layer_schema(group, layer):
    """Schema name for a medallion layer, e.g. group01_silver."""
    if layer not in LAYERS:
        raise ValueError(f"Unknown layer {layer!r}; expected one of {LAYERS}.")
    return f"{validate_group(group)}_{layer}"


def columns(connection, table):
    """(name, type) pairs for a table or temp table, in column order."""
    return [(r[0], r[1]) for r in connection.execute(f"DESCRIBE {table}").fetchall()]

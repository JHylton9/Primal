"""Project-wide defaults. Every CLI flag falls back to these values."""

from pathlib import Path

DEFAULT_GROUP = "group01"
DEFAULT_RAW_DIR = Path("data/raw")
DATA_DIR = Path("data")


def default_database(group: str) -> Path:
    """Pipeline warehouse path for a group, e.g. data/group01_jcf.duckdb."""
    return DATA_DIR / f"{group}_jcf.duckdb"

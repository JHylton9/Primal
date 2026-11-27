from pathlib import Path

DEFAULT_GROUP = "group01"
DEFAULT_RAW_DIR = Path("data/raw")
DATA_DIR = Path("data")


def default_database(group: str) -> Path:
    """Pipeline warehouse path for a group"""
    return DATA_DIR / f"{group}_jcf.duckdb"

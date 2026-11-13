"""Phase-one command line entry point; run `uv run python main.py --help`."""

import argparse
import json
import sys
from pathlib import Path

from bronze import audit, ingest


def main():
    parser = argparse.ArgumentParser(description="JCF phase 1: raw Bronze landing and audit")
    parser.add_argument("command", choices=["ingest", "audit"])
    parser.add_argument("--group", default="group01", help="Group identifier (default: group01)")
    parser.add_argument("--database", type=Path, help="Default: data/<group>_jcf.duckdb")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--source-schema", default="main", help="Operational source schema")
    args = parser.parse_args()
    database = args.database or Path("data") / f"{args.group}_jcf.duckdb"
    try:
        result = (ingest(args.raw_dir, database, args.group, args.source_schema)
                  if args.command == "ingest" else audit(database, args.group))
    except (ValueError, OSError, RuntimeError) as exc:
        parser.exit(1, f"Error: {exc}\n")
    print(json.dumps(result, indent=2, default=str))
    if args.command == "audit" and not result["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()

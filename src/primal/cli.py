import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from primal import bronze, gold, silver
from primal.config import DEFAULT_GROUP, DEFAULT_RAW_DIR, default_database


def build_parser():
    parser = argparse.ArgumentParser(prog="primal", description="JCF medallion pipeline")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--group", default=DEFAULT_GROUP, help=f"Group identifier (default: {DEFAULT_GROUP})")
    common.add_argument("--database", type=Path, help="Default: data/<group>_jcf.duckdb")
    layers = parser.add_subparsers(dest="layer", required=True)

    bronze_parser = layers.add_parser("bronze", help="Phase 1: raw landing and audit")
    bronze_cmds = bronze_parser.add_subparsers(dest="command", required=True)
    ingest_parser = bronze_cmds.add_parser("ingest", parents=[common], help="Land raw extracts")
    ingest_parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    ingest_parser.add_argument("--source-schema", default="main", help="Operational source schema")
    bronze_cmds.add_parser("audit", parents=[common], help="Verify lineage metadata and counts")

    silver_parser = layers.add_parser("silver", help="Phase 2: cleansing, unnesting, CDC/SCD2")
    silver_cmds = silver_parser.add_subparsers(dest="command", required=True)
    silver_cmds.add_parser("build", parents=[common], help="Rebuild all Silver tables from Bronze")
    
    gold_parser = layers.add_parser(
        "gold",
        help = "Phase 3: Star Schema & Analytics"
    )
    gold_cmds = gold_parser.add_subparsers(dest="command", required=True)
    gold_cmds.add_parser(
        "build",
        parents=[common],
        help="Build Gold dimensions and fact tables from Silver",
    )
    gold_cmds.add_parser(
        "analytics",
        parents=[common],
        help="Run crime, fine, and person-resolution analytics",
    )

    layers.add_parser("ui", parents=[common], help="Phase 4: open the executive analytics app")
    return parser


def analytics_app_path():
    """The brief's group01_jcf_analytics_app.py, next to the project."""
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "group01_jcf_analytics_app.py"
        if candidate.is_file():
            return candidate
    raise ValueError(
        "group01_jcf_analytics_app.py was not found. "
        "Run: uv run streamlit run group01_jcf_analytics_app.py"
    )


def launch_ui(database, group):
    """Open the Streamlit app against this group's warehouse."""
    env = os.environ.copy()
    env["PRIMAL_DATABASE"] = str(Path(database).resolve())
    env["PRIMAL_GROUP"] = group
    command = [sys.executable, "-m", "streamlit", "run", str(analytics_app_path())]
    raise SystemExit(subprocess.call(command, env=env))


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    database = args.database or default_database(args.group)
    if args.layer == "ui":
        try:
            launch_ui(database, args.group)
        except (ValueError, OSError) as exc:
            parser.exit(1, f"Error: {exc}\n")
        return
    try:
        if (args.layer, args.command) == ("bronze", "ingest"):
            result = bronze.ingest(args.raw_dir, database, args.group, args.source_schema)
        elif (args.layer, args.command) == ("bronze", "audit"):
            result = bronze.audit(database, args.group)
        elif (args.layer, args.command) == ("silver", "build"):
            result = silver.build(database, args.group)
        elif (args.layer, args.command) == ("gold", "build"):
            result = gold.build(database, args.group)
        else:
            # So the only remaining registered command is "gold analytics".
            result = gold.run_analytics(database, args.group)
    except (ValueError, OSError, RuntimeError) as exc:
        parser.exit(1, f"Error: {exc}\n")
    print(json.dumps(result, indent=2, default=str))
    if args.command == "audit" and not result["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()

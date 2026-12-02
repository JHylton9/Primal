"""Command line entry point: `primal <command>` (see `primal --help`)."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from primal import bronze, gold, silver
from primal.config import DEFAULT_GROUP, DEFAULT_RAW_DIR, default_database
from primal.validate import validate


def build_parser():
    parser = argparse.ArgumentParser(prog="primal", description="JCF medallion pipeline")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--group", default=DEFAULT_GROUP, help=f"Group identifier (default: {DEFAULT_GROUP})")
    common.add_argument("--database", type=Path, help="Default: data/<group>_jcf.duckdb")
    raw = argparse.ArgumentParser(add_help=False)
    raw.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    raw.add_argument("--source-schema", default="main", help="Operational source schema")
    report = argparse.ArgumentParser(add_help=False)
    report.add_argument("--output", type=Path, help="Default: docs/validation/<group>_validation_results.md")
    layers = parser.add_subparsers(dest="layer", required=True)

    bronze_cmds = layers.add_parser("bronze", help="Phase 1: raw landing and audit").add_subparsers(
        dest="command", required=True
    )
    bronze_cmds.add_parser("ingest", parents=[common, raw], help="Land raw extracts")
    bronze_cmds.add_parser("audit", parents=[common], help="Verify lineage metadata and counts")

    silver_cmds = layers.add_parser("silver", help="Phase 2: cleansing, unnesting, CDC/SCD2").add_subparsers(
        dest="command", required=True
    )
    silver_cmds.add_parser("build", parents=[common], help="Rebuild all Silver tables from Bronze")

    gold_cmds = layers.add_parser("gold", help="Phase 3: star schema and analytics").add_subparsers(
        dest="command", required=True
    )
    gold_cmds.add_parser("build", parents=[common], help="Build Gold dimensions and facts from Silver")
    gold_cmds.add_parser("analytics", parents=[common], help="Run crime, fine and resolution analytics")

    layers.add_parser("ui", parents=[common], help="Phase 4: open the executive analytics app")
    layers.add_parser("validate", parents=[common, report], help="Run the brief's validation suites A-C")
    layers.add_parser("run", parents=[common, raw, report], help="Bronze -> Silver -> Gold -> validate")
    return parser


def analytics_app_path():
    """The brief's group01_jcf_analytics_app.py, next to the project."""
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "group01_jcf_analytics_app.py"
        if candidate.is_file():
            return candidate
    raise ValueError(
        "group01_jcf_analytics_app.py was not found. Run: uv run streamlit run group01_jcf_analytics_app.py"
    )


def launch_ui(database, group):
    """Open the Streamlit app against this group's warehouse."""
    env = os.environ.copy()
    env["PRIMAL_DATABASE"] = str(Path(database).resolve())
    env["PRIMAL_GROUP"] = group
    command = [sys.executable, "-m", "streamlit", "run", str(analytics_app_path())]
    raise SystemExit(subprocess.call(command, env=env))


def run_all(args, database):
    """The whole pipeline in order; each stage's own quality gate stops the run on failure."""
    steps = {}
    ingested = bronze.ingest(args.raw_dir, database, args.group, args.source_schema)
    steps["bronze"] = {t["table"]: t["status"] for t in ingested["tables"]}
    steps["silver"] = {t["table"]: t["rows"] for t in silver.build(database, args.group)["tables"]}
    steps["gold"] = {t["table"]: t["rows"] for t in gold.build(database, args.group)["tables"]}
    checked = validate(database, args.group, args.output)
    steps["validate"] = {"passed": checked["passed"], "report": checked["report"]}
    return {"passed": checked["passed"], "database": str(database), "steps": steps}


COMMANDS = {
    ("bronze", "ingest"): lambda a, db: bronze.ingest(a.raw_dir, db, a.group, a.source_schema),
    ("bronze", "audit"): lambda a, db: bronze.audit(db, a.group),
    ("silver", "build"): lambda a, db: silver.build(db, a.group),
    ("gold", "build"): lambda a, db: gold.build(db, a.group),
    ("gold", "analytics"): lambda a, db: gold.run_analytics(db, a.group),
    ("validate", None): lambda a, db: validate(db, a.group, a.output),
    ("run", None): run_all,
}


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
        result = COMMANDS[(args.layer, getattr(args, "command", None))](args, database)
    except (ValueError, OSError, RuntimeError) as exc:
        parser.exit(1, f"Error: {exc}\n")
    print(json.dumps(result, indent=2, default=str))
    if "passed" in result and not result["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()

"""Faithful, transactional Bronze snapshots. No cleansing or CDC application."""

import csv
import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import duckdb

CSV_FILE = "jcf_traffic_fines.csv"
JSON_FILE = "jcf_division_crime_stats.json"
DB_FILE = "jcf_persons_operational.duckdb"
PERSON_TABLES = ("raw_wanted_persons", "raw_missing_persons", "cdc_person_status_events")
TABLES = ("b_traffic_fines", "b_division_crime_stats", *(f"b_{t}" for t in PERSON_TABLES))
AUDIT_COLUMNS = {"ingested_at", "source_filename"}


def quote(identifier):
    return '"' + identifier.replace('"', '""') + '"'


def schema_name(group):
    if not re.fullmatch(r"group[0-9]{2,}", group):
        raise ValueError("Group identifier must be 'group' followed by at least two digits.")
    return f"{group}_bronze"


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def reject_json_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")


def columns(connection, table):
    return [(r[0], r[1]) for r in connection.execute(f"DESCRIBE {table}").fetchall()]


def validate_columns(names):
    folded = [n.casefold() for n in names]
    if any(not n for n in names) or len(set(folded)) != len(names):
        raise ValueError("Empty or duplicate source columns cannot be preserved; fix the source contract.")
    if AUDIT_COLUMNS.intersection(folded):
        raise ValueError("Source columns collide with mandatory audit column names.")


def stage_csv(connection, path):
    # csv.reader preserves empty strings, leading zeroes, whitespace and blank records.
    # utf-8-sig removes only the optional encoding marker, not header whitespace.
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, strict=True)
        header = next(reader, None)
        if not header:
            raise ValueError("CSV must contain a header.")
        validate_columns(header)
        fields = ", ".join(f"{quote(name)} VARCHAR" for name in header)
        connection.execute(f"CREATE TEMP TABLE csv_input ({fields})")
        insert = f"INSERT INTO csv_input VALUES ({', '.join('?' for _ in header)})"
        batch = []
        count = 0
        for row in reader:
            if row == []:
                row = [""] * len(header)
            if len(row) != len(header):
                raise ValueError(f"CSV record ending at line {reader.line_num} has the wrong field count.")
            batch.append(row)
            count += 1
            if len(batch) == 1000:
                connection.executemany(insert, batch)
                batch.clear()
        if batch:
            connection.executemany(insert, batch)
    return count


def append_table(connection, schema, name, source_query, timestamp, filename):
    target = f"{quote(schema)}.{quote(name)}"
    connection.execute(f"CREATE TEMP TABLE staged AS {source_query}")
    validate_columns([name for name, _ in columns(connection, "staged")])
    connection.execute("ALTER TABLE staged ADD COLUMN ingested_at TIMESTAMP")
    connection.execute("ALTER TABLE staged ADD COLUMN source_filename VARCHAR")
    connection.execute("UPDATE staged SET ingested_at = ?, source_filename = ?", [timestamp, filename])
    connection.execute(f"CREATE TABLE IF NOT EXISTS {target} AS SELECT * FROM staged LIMIT 0")
    if columns(connection, target) != columns(connection, "staged"):
        raise ValueError(f"Source schema changed for {name}; existing Bronze data has been preserved.")
    count = connection.execute("SELECT COUNT(*) FROM staged").fetchone()[0]
    connection.execute(f"INSERT INTO {target} SELECT * FROM staged")
    connection.execute("DROP TABLE staged")
    return count


def ingest(raw_dir, database, group, source_schema="main"):
    schema = schema_name(group)
    raw_dir, database = Path(raw_dir).resolve(), Path(database).resolve()
    files = [raw_dir / name for name in (CSV_FILE, JSON_FILE, DB_FILE)]
    for path in files:
        if not path.is_file():
            raise ValueError(f"Required source not found: {path}")
        if path == database:
            raise ValueError("The destination must be separate from all raw source files.")
    if Path(str(files[2]) + ".wal").exists():
        raise ValueError("Close/checkpoint the operational database before ingesting its snapshot.")
    hashes = {path.name: digest(path) for path in files}
    database.parent.mkdir(parents=True, exist_ok=True)
    manifest = f"{quote(schema)}.b_ingestion_manifest"
    timestamp = datetime.now(timezone.utc).replace(tzinfo=None)
    try:
        with duckdb.connect(str(database)) as connection:
            # ATTACH does not accept a prepared parameter; escape the SQL literal.
            source_path = str(files[2]).replace("'", "''")
            connection.execute(f"ATTACH '{source_path}' AS operational (READ_ONLY)")
            connection.execute("BEGIN TRANSACTION")
            try:
                connection.execute(f"CREATE SCHEMA IF NOT EXISTS {quote(schema)}")
                connection.execute(f"""CREATE TABLE IF NOT EXISTS {manifest} (
                    source_filename VARCHAR, source_sha256 VARCHAR, table_name VARCHAR,
                    row_count BIGINT, ingested_at TIMESTAMP,
                    PRIMARY KEY (source_filename, source_sha256, table_name))""")
                results = []
                sources = [(CSV_FILE, "b_traffic_fines"), (JSON_FILE, "b_division_crime_stats")]
                sources += [(DB_FILE, f"b_{name}") for name in PERSON_TABLES]
                for filename, table in sources:
                    exists = connection.execute(
                        f"SELECT 1 FROM {manifest} WHERE source_filename=? AND source_sha256=? AND table_name=?",
                        [filename, hashes[filename], table],
                    ).fetchone()
                    if exists:
                        results.append({"table": table, "status": "skipped", "rows_appended": 0})
                        continue
                    if filename == CSV_FILE:
                        stage_csv(connection, files[0])
                        query = "SELECT * FROM csv_input"
                    elif filename == JSON_FILE:
                        # Keep the complete document, including nested arrays and wrapper objects.
                        payload = files[1].read_text(encoding="utf-8")
                        json.loads(payload, parse_constant=reject_json_constant)
                        connection.execute("CREATE TEMP TABLE json_input (raw_document JSON)")
                        connection.execute("INSERT INTO json_input VALUES (?)", [payload])
                        query = "SELECT * FROM json_input"
                    else:
                        source = table.removeprefix("b_")
                        query = f"SELECT * FROM operational.{quote(source_schema)}.{quote(source)}"
                    count = append_table(connection, schema, table, query, timestamp, filename)
                    connection.execute(f"INSERT INTO {manifest} VALUES (?, ?, ?, ?, ?)",
                                       [filename, hashes[filename], table, count, timestamp])
                    results.append({"table": table, "status": "loaded", "rows_appended": count})
                if hashes != {p.name: digest(p) for p in files}:
                    raise ValueError("Source changed during ingestion; retry with closed, stable extracts.")
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
    except (duckdb.Error, csv.Error, UnicodeError) as exc:
        raise ValueError(f"Bronze ingestion failed: {exc}") from exc
    return {"schema": schema, "database": str(database), "ingested_at_utc": timestamp, "tables": results}


def audit(database, group):
    schema = schema_name(group)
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
                    f"SELECT coalesce(sum(row_count),0) FROM {quote(schema)}.b_ingestion_manifest WHERE table_name=?",
                    [name],
                ).fetchone()[0]
                checks.append({"table_name": name, "row_count": row[0], "latest_ingest": row[1],
                               "missing_metadata": row[2], "manifest_rows": expected,
                               "passed": row[2] == 0 and row[0] == expected})
    except duckdb.Error as exc:
        raise ValueError(f"Bronze audit failed: {exc}") from exc
    return {"schema": schema, "passed": all(c["passed"] for c in checks), "tables": checks}

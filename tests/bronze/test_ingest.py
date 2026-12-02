"""Synthetic contract checks, never presented as official JCF results."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import duckdb

from primal.bronze import CSV_FILE, DB_FILE, JSON_FILE, PERSON_TABLES, audit, digest, ingest


class BronzeTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.raw = Path(self.temp.name) / "raw"
        self.raw.mkdir()
        self.db = Path(self.temp.name) / "group99_jcf.duckdb"
        (self.raw / CSV_FILE).write_text(
            ' Offence Code ,Fine ($),Notes\n001,"$1,000.00 ",NULL\n002,,"  keep  "\n\n',
            encoding="utf-8",
        )
        self.payload = '{ "divisions": [{"name":"TEST", "years":[{"2026":null}]}] }'
        (self.raw / JSON_FILE).write_text(self.payload, encoding="utf-8")
        with duckdb.connect(str(self.raw / DB_FILE)) as c:
            for table in PERSON_TABLES:
                c.execute(f"CREATE TABLE {table} (person_id VARCHAR, status VARCHAR, observed_at DATE)")
                c.execute(f"INSERT INTO {table} VALUES ('001', ' TEST ', DATE '2026-01-01'), (NULL, NULL, NULL)")

    def load(self):
        return ingest(self.raw, self.db, "group99")

    def test_preservation_retry_append_and_audit(self):
        source_hash = digest(self.raw / DB_FILE)
        self.assertEqual(sum(t["rows_appended"] for t in self.load()["tables"]), 10)
        with duckdb.connect(str(self.db)) as c:
            self.assertEqual(
                c.execute('SELECT " Offence Code ", "Fine ($)", Notes FROM group99_bronze.b_traffic_fines').fetchall(),
                [("001", "$1,000.00 ", "NULL"), ("002", "", "  keep  "), ("", "", "")],
            )
            self.assertEqual(
                c.execute("SELECT raw_document::VARCHAR FROM group99_bronze.b_division_crime_stats").fetchone()[0],
                self.payload,
            )
            self.assertEqual(json.loads(self.payload)["divisions"][0]["years"], [{"2026": None}])
            self.assertEqual(
                c.execute("SELECT typeof(observed_at) FROM group99_bronze.b_raw_wanted_persons LIMIT 1").fetchone()[0],
                "DATE",
            )
            self.assertEqual(
                c.execute("SELECT status FROM group99_bronze.b_raw_wanted_persons WHERE person_id='001'").fetchone()[0],
                " TEST ",
            )
        self.assertEqual(digest(self.raw / DB_FILE), source_hash)
        self.assertTrue(all(t["status"] == "skipped" for t in self.load()["tables"]))
        with (self.raw / CSV_FILE).open("a", encoding="utf-8") as f:
            f.write("003,$500,new\n")
        self.assertEqual(self.load()["tables"][0]["rows_appended"], 4)
        self.assertTrue(audit(self.db, "group99")["passed"])
        with duckdb.connect(str(self.db)) as c:
            c.execute("UPDATE group99_bronze.b_traffic_fines SET source_filename=NULL")
        self.assertFalse(audit(self.db, "group99")["passed"])

    def test_rollback_on_late_source_failure(self):
        with duckdb.connect(str(self.raw / DB_FILE)) as c:
            c.execute("DROP TABLE cdc_person_status_events")
        with self.assertRaisesRegex(ValueError, "cdc_person_status_events"):
            self.load()
        with duckdb.connect(str(self.db)) as c:
            self.assertEqual(
                c.execute(
                    "SELECT count(*) FROM information_schema.tables WHERE table_schema='group99_bronze'"
                ).fetchone()[0],
                0,
            )

    def test_schema_drift_preserves_existing_snapshot(self):
        self.load()
        (self.raw / CSV_FILE).write_text("changed_header\nnew\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "schema changed"):
            self.load()
        self.assertEqual(audit(self.db, "group99")["tables"][0]["row_count"], 3)

    def test_invalid_inputs(self):
        for header in ("ingested_at", "Name,name", ",Name"):
            (self.raw / CSV_FILE).write_text(header + "\nx\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "columns"):
                self.load()
        with self.assertRaises(ValueError):
            ingest(self.raw, self.db, "groupXX")
        (self.raw / CSV_FILE).unlink()
        with self.assertRaisesRegex(ValueError, "Required source"):
            self.load()

    def test_malformed_json_rolls_back_existing_batch(self):
        self.load()
        before = audit(self.db, "group99")
        with (self.raw / CSV_FILE).open("a", encoding="utf-8") as f:
            f.write("003,$500,new\n")
        (self.raw / JSON_FILE).write_text('{"bad":NaN}', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Invalid JSON constant"):
            self.load()
        self.assertEqual(audit(self.db, "group99"), before)

    def test_bad_csv_record_is_not_discarded(self):
        (self.raw / CSV_FILE).write_text("a,b\n1,2,3\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "field count"):
            self.load()

    def test_empty_source_tables_and_header_only_csv(self):
        (self.raw / CSV_FILE).write_text("a,b\n", encoding="utf-8")
        with duckdb.connect(str(self.raw / DB_FILE)) as c:
            for table in PERSON_TABLES:
                c.execute(f"DELETE FROM {table}")
        self.load()
        result = audit(self.db, "group99")
        self.assertTrue(result["passed"])
        self.assertEqual([t["row_count"] for t in result["tables"]], [0, 1, 0, 0, 0])

    def test_cli_ingest_audit_and_failure_exit(self):
        command = [
            sys.executable,
            "-m",
            "primal",
            "bronze",
            "ingest",
            "--group",
            "group99",
            "--database",
            str(self.db),
            "--raw-dir",
            str(self.raw),
        ]
        result = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(json.loads(result.stdout)["tables"]), 5)
        audit_command = command[:4] + ["audit", "--group", "group99", "--database", str(self.db)]
        result = subprocess.run(audit_command, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout)["passed"])
        (self.raw / JSON_FILE).unlink()
        result = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)
        self.assertIn("Required source", result.stderr)


if __name__ == "__main__":
    unittest.main()

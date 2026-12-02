"""Silver build contract tests (synthetic fixtures only, never official JCF results)."""

import copy
import json
import subprocess
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

import duckdb

from primal.bronze import ingest
from primal.silver import build
from tests.silver.fixtures import CRIME_DOC, HEADER, write_raw

GROUP = "group99"


class SilverTestCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.raw = Path(temp.name) / "raw"
        self.db = Path(temp.name) / "group99_jcf.duckdb"

    def land(self, **kwargs):
        write_raw(self.raw, **kwargs)
        ingest(self.raw, self.db, GROUP)

    def query(self, sql):
        with duckdb.connect(str(self.db), read_only=True) as c:
            return c.execute(sql).fetchall()


class TrafficFinesTest(SilverTestCase):
    def test_sanitizes_types_and_drops_phantom_and_duplicate_rows(self):
        self.land()
        result = build(self.db, GROUP)["tables"][0]
        self.assertEqual(result["source_rows"], 5)
        self.assertEqual(result["dropped"], {"phantom_rows": 2, "exact_duplicates": 1})
        rows = self.query("SELECT * EXCLUDE (source_filename, ingested_at) FROM group99_silver.s_traffic_fines")
        self.assertEqual(
            rows,
            [
                (1, "Speeding In Zone", Decimal("1000.00"), 2, True, "Section 55(3)"),
                (7, "Careless Driving", Decimal("25000.00"), 10, False, "Section 59(1)"),
            ],
        )
        types = dict(
            self.query(
                "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 's_traffic_fines'"
            )
        )
        self.assertEqual(types["fine_amount_jmd"], "DECIMAL(14,2)")
        self.assertEqual(types["is_mca"], "BOOLEAN")

    def test_unparseable_value_fails_loudly_and_keeps_previous_silver(self):
        self.land()
        build(self.db, GROUP)
        self.land(fines=HEADER + "1,X,$12abc,2,N,S1\n")
        with self.assertRaisesRegex(ValueError, "unparseable_values"):
            build(self.db, GROUP)
        self.assertEqual(self.query("SELECT count(*) FROM group99_silver.s_traffic_fines")[0][0], 2)

    def test_conflicting_duplicate_offence_code_fails(self):
        self.land(fines="CONS_NUM,DESCRIPTION,FINE_AMOUNT,POINTS,MCA,SECTION_OF_RTA\n1,A,$1,2,N,S1\n1,B,$5,2,N,S1\n")
        with self.assertRaisesRegex(ValueError, "conflicting_duplicate_codes"):
            build(self.db, GROUP)

    def test_fractional_points_are_rejected_not_rounded(self):
        self.land(fines="CONS_NUM,DESCRIPTION,FINE_AMOUNT,POINTS,MCA,SECTION_OF_RTA\n1,A,$1,2.5,N,S1\n")
        with self.assertRaisesRegex(ValueError, "unparseable_values"):
            build(self.db, GROUP)

    def test_reads_only_the_latest_bronze_snapshot(self):
        self.land()
        self.land(fines=HEADER + "9,New,$300,1,N,S9\n")
        self.assertEqual(self.query("SELECT count(*) FROM group99_bronze.b_traffic_fines")[0][0], 6)
        build(self.db, GROUP)
        self.assertEqual(self.query("SELECT offence_code FROM group99_silver.s_traffic_fines"), [(9,)])

    def test_rebuild_is_deterministic(self):
        self.land()
        first = build(self.db, GROUP)
        snapshot = self.query("SELECT * FROM group99_silver.s_traffic_fines")
        self.assertEqual(build(self.db, GROUP), first)
        self.assertEqual(self.query("SELECT * FROM group99_silver.s_traffic_fines"), snapshot)


class CrimeStatsTest(SilverTestCase):
    def test_unnests_to_long_format_with_totals(self):
        self.land()
        tables = {t["table"]: t["rows"] for t in build(self.db, GROUP)["tables"]}
        self.assertEqual(tables["s_division_crime_stats"], 2 * 2 * 3)
        self.assertEqual(tables["s_division_crime_totals"], 4)
        self.assertEqual(
            self.query("SELECT DISTINCT division FROM group99_silver.s_division_crime_stats ORDER BY 1"),
            [("Kingston Central",), ("St. Ann",)],
        )
        self.assertEqual(
            self.query(
                "SELECT year, grand_total, reported_pct_change FROM group99_silver.s_division_crime_totals "
                "WHERE division = 'St. Ann' ORDER BY year"
            ),
            [(2025, 8, None), (2026, 12, Decimal("50.00"))],
        )

    def test_grand_total_rule_is_enforced(self):
        doc = copy.deepcopy(CRIME_DOC)
        doc[0]["stats_2025"]["grand_total"] = 24  # wrongly includes persons_injured
        self.land(crime=doc)
        with self.assertRaisesRegex(ValueError, "grand_total_mismatch"):
            build(self.db, GROUP)

    def test_pct_change_is_reconciled(self):
        doc = copy.deepcopy(CRIME_DOC)
        doc[1]["pct_change_total"] = "+40.0%"
        self.land(crime=doc)
        with self.assertRaisesRegex(ValueError, "pct_change_mismatch"):
            build(self.db, GROUP)

    def test_schema_drift_in_json_is_rejected(self):
        doc = copy.deepcopy(CRIME_DOC)
        doc[0]["region"] = "Kingston"
        doc[0]["stats_2026"]["murder"] = "five"
        self.land(crime=doc)
        with self.assertRaisesRegex(ValueError, "unexpected_json_keys.*unparseable_counts|unparseable_counts"):
            build(self.db, GROUP)

    def test_wrapper_object_is_rejected(self):
        self.land(crime={"divisions": CRIME_DOC})
        with self.assertRaisesRegex(ValueError, "top-level JSON array"):
            build(self.db, GROUP)


class GateAndCliTest(SilverTestCase):
    def test_refuses_without_bronze(self):
        with self.assertRaisesRegex(ValueError, "bronze ingest"):
            build(self.db, GROUP)

    def test_cli_build(self):
        self.land()
        command = [sys.executable, "-m", "primal", "silver", "build", "--group", GROUP, "--database", str(self.db)]
        result = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(json.loads(result.stdout)["tables"]), 4)


if __name__ == "__main__":
    unittest.main()

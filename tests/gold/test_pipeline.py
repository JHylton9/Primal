"""Gold star schema, window analytics, and the executive app's read models."""

import inspect
import json
import subprocess
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

import duckdb
from group01_jcf_analytics_app import bronze_records, bronze_summary, gold_snapshot, silver_history
from tests.silver.fixtures import write_raw

from primal.bronze import ingest
from primal.cli import analytics_app_path, build_parser
from primal.gold import build, run_analytics
from primal.gold.analytics import crime_rankings, fine_trends, resolution_metrics
from primal.gold.build import build as build_gold
from primal.silver import build as build_silver

GROUP = "group99"


class GoldTestCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.raw = Path(temp.name) / "raw"
        self.db = Path(temp.name) / "group99_jcf.duckdb"

    def land(self, **kwargs):
        write_raw(self.raw, **kwargs)
        ingest(self.raw, self.db, GROUP)
        build_silver(self.db, GROUP)

    def query(self, sql):
        with duckdb.connect(str(self.db), read_only=True) as connection:
            return connection.execute(sql).fetchall()


class StarSchemaTest(GoldTestCase):
    def test_builds_stable_star_schema_and_window_measures(self):
        self.land()
        first = build(self.db, GROUP)
        second = build(self.db, GROUP)
        self.assertEqual(first["schema"], "group99_gold")
        self.assertEqual(first["tables"], second["tables"])
        self.assertEqual(
            [table["table"] for table in first["tables"]],
            [
                "dim_division",
                "dim_crime_category",
                "dim_offence",
                "dim_person_status",
                "fact_crime_category",
                "fact_divisional_crime",
                "fact_fine_tier",
                "fact_person_status_history",
            ],
        )
        divisions = self.query("SELECT division_key, division FROM group99_gold.dim_division ORDER BY division_key")
        self.assertEqual(
            divisions,
            [
                (1, "Kingston Central"),
                (2, "Kingston Western"),
                (3, "St. Andrew Central"),
                (4, "St. Ann"),
                (5, "St. James"),
                (6, "Westmoreland"),
            ],
        )
        columns = [row[0] for row in self.query("DESCRIBE group99_gold.fact_divisional_crime")]
        self.assertIn("murder_2026", columns)
        murder = self.query(
            """
            SELECT year, murder_2026, grand_total, reported_pct_change
            FROM group99_gold.fact_divisional_crime
            WHERE division = 'Kingston Central'
            ORDER BY year
            """
        )
        self.assertEqual(murder, [(2025, 0, 20, None), (2026, 5, 15, Decimal("-25.00"))])
        fines = self.query(
            """
            SELECT penalty_tier, offence_code, cumulative_fines_jmd, three_offence_average_jmd
            FROM group99_gold.fact_fine_tier
            ORDER BY penalty_tier
            """
        )
        self.assertEqual(fines[0][0:3], (1, 1, Decimal("1000.00")))
        self.assertAlmostEqual(fines[0][3], 1000.0)
        self.assertEqual(fines[1][0:3], (2, 7, Decimal("26000.00")))
        self.assertAlmostEqual(fines[1][3], 13000.0)
        history = self.query(
            """
            SELECT current_status, is_current
            FROM group99_gold.fact_person_status_history
            WHERE person_name = 'DAVE EDWARDS'
            ORDER BY valid_from
            """
        )
        self.assertEqual(history, [("WANTED", False), ("APPREHENDED", True)])
        orphans = self.query(
            """
            SELECT count(*) FROM group99_gold.fact_crime_category AS fact
            ANTI JOIN group99_gold.dim_division AS dim ON fact.division_key = dim.division_key
            """
        )
        self.assertEqual(orphans[0][0], 0)

    def test_missing_murder_2026_rolls_back_the_gold_schema(self):
        crime = [{"division": "A", "stats_2024": {"robbery": 1, "grand_total": 1}, "pct_change_total": None}]
        self.land(crime=crime)
        with self.assertRaisesRegex(ValueError, "murder_2026"):
            build(self.db, GROUP)
        remaining = self.query(
            "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'group99_gold'"
        )
        self.assertEqual(remaining[0][0], 0)

    def test_missing_silver_fails_before_writing_gold(self):
        duckdb.connect(str(self.db)).close()
        with self.assertRaisesRegex(ValueError, "s_division_crime_stats"):
            build_gold(self.db, GROUP)


class AnalyticsTest(GoldTestCase):
    def test_required_sql_constructs_are_in_the_analytics(self):
        ranking_sql = inspect.getsource(crime_rankings).lower()
        fine_sql = inspect.getsource(fine_trends)
        resolution_sql = inspect.getsource(resolution_metrics).lower()
        self.assertIn("with ", ranking_sql)
        self.assertIn("rank()", ranking_sql)
        self.assertIn("dense_rank()", ranking_sql)
        self.assertIn("ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", fine_sql)
        self.assertIn("ROWS BETWEEN 2 PRECEDING AND CURRENT ROW", fine_sql)
        self.assertIn("partition by", resolution_sql)
        build_sql = Path("src/primal/gold/build.py").read_text(encoding="utf-8")
        self.assertIn("ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW", build_sql)
        self.assertIn("ROWS BETWEEN 2 PRECEDING AND CURRENT ROW", build_sql)

    def test_rankings_shares_and_resolution_rates(self):
        self.land()
        build(self.db, GROUP)
        result = run_analytics(self.db, GROUP)
        murder_2026 = {
            row["division"]: row
            for row in result["crime_rankings"]
            if row["year"] == 2026 and row["crime_category"] == "murder"
        }
        self.assertEqual(murder_2026["St. Ann"]["division_rank"], 1)
        self.assertEqual(murder_2026["St. Ann"]["division_dense_rank"], 1)
        self.assertAlmostEqual(float(murder_2026["St. Ann"]["year_over_year_pct_change"]), 50.0)
        self.assertAlmostEqual(float(murder_2026["St. Ann"]["division_share_pct"]), 54.55)
        self.assertEqual(murder_2026["Kingston Central"]["division_rank"], 2)
        self.assertAlmostEqual(float(murder_2026["Kingston Central"]["year_over_year_pct_change"]), -50.0)
        fines = result["fine_trends"]
        self.assertEqual(fines[1]["verified_running_total_jmd"], fines[1]["cumulative_fines_jmd"])
        self.assertAlmostEqual(fines[1]["verified_three_offence_average_jmd"], 13000.0)
        resolution = {(row["division"], row["record_type"]): row for row in result["resolution_metrics"]}
        self.assertAlmostEqual(float(resolution[("St. James", "WANTED")]["apprehension_pct"]), 100.0)
        self.assertIsNone(resolution[("St. Ann", "MISSING")]["apprehension_pct"])
        self.assertAlmostEqual(float(resolution[("St. Andrew Central", "MISSING")]["resolution_pct"]), 100.0)
        self.assertAlmostEqual(float(resolution[("Westmoreland", "WANTED")]["resolution_pct"]), 0.0)

    def test_rank_and_dense_rank_diverge_on_ties(self):
        self.land()
        build(self.db, GROUP)
        with duckdb.connect(str(self.db)) as connection:
            connection.execute(
                """
                UPDATE group99_gold.fact_crime_category
                SET incident_count = 6
                WHERE division = 'Kingston Central' AND year = 2026 AND crime_category = 'murder'
                """
            )
            connection.execute(
                """
                INSERT INTO group99_gold.fact_crime_category
                SELECT division_key, crime_category_key, 'Portland', year, crime_category, 1
                FROM group99_gold.fact_crime_category
                WHERE division = 'St. Ann' AND year = 2026 AND crime_category = 'murder'
                """
            )
            rows = {
                row["division"]: row
                for row in crime_rankings(connection, "group99_gold")
                if row["year"] == 2026 and row["crime_category"] == "murder"
            }
        self.assertEqual(rows["St. Ann"]["division_rank"], 1)
        self.assertEqual(rows["Kingston Central"]["division_rank"], 1)
        self.assertEqual(rows["Portland"]["division_rank"], 3)
        self.assertEqual(rows["Portland"]["division_dense_rank"], 2)

    def test_cli_build_and_analytics(self):
        self.land()
        command = [
            sys.executable,
            "-m",
            "primal",
            "gold",
            "build",
            "--group",
            GROUP,
            "--database",
            str(self.db),
        ]
        result = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(json.loads(result.stdout)["tables"]), 8)
        analytics = command[:4] + ["analytics", "--group", GROUP, "--database", str(self.db)]
        result = subprocess.run(analytics, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertIn("crime_rankings", payload)
        self.assertIn("fine_trends", payload)
        self.assertIn("resolution_metrics", payload)


class AppReadModelTest(GoldTestCase):
    def test_each_layer_is_readable_and_history_filters_work(self):
        self.land()
        build(self.db, GROUP)
        summary = bronze_summary(self.db, GROUP)
        self.assertTrue(summary["passed"])
        self.assertEqual(summary["tables"][0]["row_count"], 5)
        self.assertEqual(len(summary["manifest"]), 5)
        preview = bronze_records(self.db, GROUP, "b_traffic_fines", limit=2)
        self.assertEqual(len(preview), 2)
        self.assertIn("ingested_at", preview[0])
        self.assertEqual(preview[0]["source_filename"], "jcf_traffic_fines.csv")
        active = silver_history(self.db, GROUP, name="dave", division="St. James", state="Active")
        self.assertEqual([row["person_name"] for row in active], ["DAVE EDWARDS"])
        self.assertTrue(active[0]["is_current"])
        expired = silver_history(self.db, GROUP, name="dave", state="Expired")
        self.assertEqual(len(expired), 1)
        self.assertFalse(expired[0]["is_current"])
        snapshot = gold_snapshot(self.db, GROUP)
        self.assertEqual(snapshot["kpis"]["murder_leader"], "St. Ann")
        self.assertEqual(snapshot["kpis"]["wanted_apprehension_pct"], 33.33)
        self.assertEqual(snapshot["kpis"]["resolution_pct"], 40.0)
        self.assertEqual(snapshot["kpis"]["cumulative_fines_jmd"], Decimal("26000.00"))

    def test_app_file_and_ui_command_are_present(self):
        self.assertTrue(analytics_app_path().is_file())
        args = build_parser().parse_args(["ui", "--group", "group01"])
        self.assertEqual(args.layer, "ui")
        self.assertEqual(args.group, "group01")


if __name__ == "__main__":
    unittest.main()

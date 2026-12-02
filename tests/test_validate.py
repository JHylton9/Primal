import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import duckdb

from primal.cli import main
from primal.validate import validate
from tests.silver.fixtures import write_raw

GROUP = "group99"


class ValidateTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.raw, self.db, self.report = self.root / "raw", self.root / "group99_jcf.duckdb", self.root / "report.md"
        write_raw(self.raw)

    def run_pipeline(self):
        main(
            [
                "run",
                "--group",
                GROUP,
                "--database",
                str(self.db),
                "--raw-dir",
                str(self.raw),
                "--output",
                str(self.report),
            ]
        )

    def test_run_builds_every_layer_and_passes_validation(self):
        self.run_pipeline()
        result = validate(self.db, GROUP, self.report)
        self.assertTrue(result["passed"], result)
        self.assertEqual([s["rows"] for s in result["suites"]], [2, 4, 2])
        text = self.report.read_text()
        self.assertIn("Overall: **PASS**", text)
        self.assertIn("FROM group99_gold.fact_divisional_crime", text)
        self.assertNotIn("groupXX", text)

    def test_wrong_gold_grain_fails_validation(self):
        self.run_pipeline()
        with duckdb.connect(str(self.db)) as c:
            c.execute("INSERT INTO group99_gold.fact_divisional_crime SELECT * FROM group99_gold.fact_divisional_crime")
        result = validate(self.db, GROUP, self.report)
        self.assertFalse(result["passed"])
        self.assertIn("one row per division", " ".join(result["suites"][2]["failures"]))
        self.assertIn("Overall: **FAIL**", self.report.read_text())

    def test_cli_exit_code_reflects_validation(self):
        self.run_pipeline()
        command = [
            sys.executable,
            "-m",
            "primal",
            "validate",
            "--group",
            GROUP,
            "--database",
            str(self.db),
            "--output",
            str(self.report),
        ]
        result = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout)["passed"])
        with duckdb.connect(str(self.db)) as c:
            c.execute("UPDATE group99_silver.s_person_history SET is_current = TRUE")
        result = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual(result.returncode, 1)


if __name__ == "__main__":
    unittest.main()

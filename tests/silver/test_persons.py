"""s_person_history: CDC + SCD Type 2 contract tests (synthetic fixtures only)."""

import tempfile
import unittest
from datetime import datetime as dt
from pathlib import Path

import duckdb

from primal.bronze import ingest
from primal.silver import build
from tests.silver.fixtures import EVENTS, WANTED, write_raw

GROUP = "group99"
COLUMNS = "person_key, current_status, valid_from, valid_to, is_current"


class PersonHistoryTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.raw = Path(temp.name) / "raw"
        self.db = Path(temp.name) / "group99_jcf.duckdb"

    def land(self, **persons):
        write_raw(self.raw, persons=persons)
        ingest(self.raw, self.db, GROUP)
        return build(self.db, GROUP)["tables"][-1]

    def history(self, where="TRUE", columns=COLUMNS):
        with duckdb.connect(str(self.db), read_only=True) as c:
            return c.execute(
                f"SELECT {columns} FROM group99_silver.s_person_history WHERE {where} "
                "ORDER BY record_type, person_id, valid_from"
            ).fetchall()

    def test_brief_validation_query_shape(self):
        self.land()
        with duckdb.connect(str(self.db), read_only=True) as c:
            rows = c.execute("""SELECT person_id, person_name, current_status, valid_from, valid_to, is_current
                FROM group99_silver.s_person_history WHERE person_name IN ('DAVE EDWARDS', 'Tiana Williams')
                ORDER BY person_id, valid_from ASC""").fetchall()
        self.assertEqual(
            rows,
            [
                (101, "DAVE EDWARDS", "WANTED", dt(2026, 1, 10), dt(2026, 3, 1, 9, 30), False),
                (101, "DAVE EDWARDS", "APPREHENDED", dt(2026, 3, 1, 9, 30), None, True),
                (201, "Tiana Williams", "MISSING", dt(2026, 2, 5), dt(2026, 3, 4, 11), False),
                (201, "Tiana Williams", "LOCATED_SAFE", dt(2026, 3, 4, 11), None, True),
            ],
        )

    def test_summary_counts_replays_and_noops(self):
        result = self.land()
        # 5 people; Edwards, Williams and Brown have 2 versions each.
        self.assertEqual((result["rows"], result["persons"], result["current_rows"]), (8, 5, 5))
        # 6 events received: one exact replay and one no-op create no version.
        self.assertEqual(result["events"], {"received": 6, "applied": 4, "ignored": 2})

    def test_cdc_insert_creates_person_without_a_none_row(self):
        self.land()
        self.assertEqual(
            self.history("person_id = 108", "current_status, division, valid_from, valid_to, change_type"),
            [
                ("WANTED", "Kingston Central", dt(2026, 3, 5, 16, 45), dt(2026, 3, 6, 10), "INSERT"),
                ("WANTED", "Kingston Western", dt(2026, 3, 6, 10), None, "UPDATE"),
            ],
        )

    def test_noop_update_keeps_one_version_and_cleans_values(self):
        self.land()
        self.assertEqual(
            self.history("person_id = 102", "person_name, person_name_key, current_status, version"),
            [("LEROY GRAY", "LEROY GRAY", "WANTED", 1)],
        )

    def test_same_id_in_both_registers_are_different_people(self):
        self.land()
        self.assertEqual(
            self.history("person_id = 101", "person_key, person_name, gender, age, offence"),
            [
                ("MISSING-101", "Kim Lee", "female", 30, None),
                ("WANTED-101", "DAVE EDWARDS", None, None, "Murder"),
                ("WANTED-101", "DAVE EDWARDS", None, None, "Murder"),
            ],
        )

    def test_events_apply_in_time_order_not_arrival_order(self):
        events = [
            (7, 102, "WANTED", None, None, None, "APPREHENDED", "CHARGED", "UPDATE", "2026-03-09 10:00"),
            (6, 102, "WANTED", None, None, None, "WANTED", "APPREHENDED", "UPDATE", "2026-03-08 10:00"),
        ]
        self.land(events=events)
        self.assertEqual([r[1] for r in self.history("person_id = 102")], ["WANTED", "APPREHENDED", "CHARGED"])

    def test_scd2_invariants_hold(self):
        self.land()
        rows = self.history(columns="person_key, valid_from, valid_to, is_current")
        by_person = {}
        for key, start, end, current in rows:
            by_person.setdefault(key, []).append((start, end, current))
        for versions in by_person.values():
            self.assertEqual(sum(v[2] for v in versions), 1)  # exactly one current
            self.assertIsNone(versions[-1][1])  # current is open-ended
            for (_, end, _), (start, _, _) in zip(versions, versions[1:], strict=False):
                self.assertEqual(end, start)  # contiguous, no overlap

    def test_previous_status_mismatch_fails(self):
        bad = [(9, 201, "MISSING", "Tiana Williams", "14", "X", "WANTED", "LOCATED_SAFE", "UPDATE", "2026-03-04 11:00")]
        with self.assertRaisesRegex(ValueError, "previous_status_mismatch"):
            self.land(events=bad)

    def test_update_for_unknown_person_fails(self):
        bad = [(9, 999, "WANTED", "NOBODY", "Murder", "X", "WANTED", "APPREHENDED", "UPDATE", "2026-03-04 11:00")]
        with self.assertRaisesRegex(ValueError, "update_without_prior_state"):
            self.land(events=bad)

    def test_insert_for_existing_person_fails(self):
        bad = [(9, 101, "WANTED", "DAVE EDWARDS", "Murder", "X", "NONE", "WANTED", "INSERT", "2026-03-04 11:00")]
        with self.assertRaisesRegex(ValueError, "insert_for_existing_person"):
            self.land(events=bad)

    def test_event_before_starting_state_fails(self):
        bad = [(9, 101, "WANTED", "DAVE EDWARDS", "Murder", "X", "WANTED", "APPREHENDED", "UPDATE", "2025-12-01 09:00")]
        with self.assertRaisesRegex(ValueError, "event_before_starting_state"):
            self.land(events=bad)

    def test_unsupported_event_type_fails(self):
        bad = [(9, 101, "WANTED", "DAVE EDWARDS", "Murder", "X", "WANTED", "REMOVED", "DELETE", "2026-03-04 11:00")]
        with self.assertRaisesRegex(ValueError, "unsupported_event_types"):
            self.land(events=bad)

    def test_conflicting_event_ids_fail(self):
        bad = [EVENTS[1], (*EVENTS[1][:7], "RELEASED", *EVENTS[1][8:])]
        with self.assertRaisesRegex(ValueError, "conflicting_event_ids"):
            self.land(events=bad)

    def test_duplicate_starting_person_fails(self):
        with self.assertRaisesRegex(ValueError, "duplicate_starting_persons"):
            self.land(wanted=[*WANTED, WANTED[0]], events=[])


if __name__ == "__main__":
    unittest.main()

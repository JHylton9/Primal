"""Synthetic raw extracts for Silver tests. Deliberately messier than the real files."""

import json

import duckdb

from primal.bronze import CSV_FILE, DB_FILE, JSON_FILE

# Unformatted headers, currency text, padding, a blank record, a NULL-token row and an exact duplicate.
HEADER = " CONS_NUM , Description ,FINE_AMOUNT,Points,mca,Section of RTA\n"
MESSY_FINES = HEADER + (
    '001,"  Speeding   In Zone ","$1,000.00 ", 2 ,y,Section 55(3)\n'
    '7,Careless Driving,"J$25,000",10,N,  Section 59(1)\n'
    "\n"
    "NULL,NULL,NULL,NULL,NULL,NULL\n"
    '7,Careless Driving,"J$25,000",10,N,  Section 59(1)\n'
)


def division(name, y1, y2, pct):
    def stats(murder, shooting, injured, total=None):
        counts = {"murder": murder, "shooting": shooting, "persons_injured": injured}
        counts["grand_total"] = murder + shooting if total is None else total
        return counts

    return {"division": name, "stats_2025": stats(*y1), "stats_2026": stats(*y2), "pct_change_total": pct}


CRIME_DOC = [
    division(" Kingston  Central ", (10, 10, 4), (5, 10, 9), "-25.0%"),  # 20 -> 15
    division("St. Ann", (4, 4, 1), (6, 6, 0), "+50.0%"),  # 8 -> 12
]


WANTED_SCHEMA = "person_id INTEGER, name VARCHAR, offence VARCHAR, division VARCHAR, date_listed DATE, status VARCHAR"
MISSING_SCHEMA = (
    "person_id INTEGER, name VARCHAR, gender VARCHAR, age INTEGER, division VARCHAR, date_reported DATE, status VARCHAR"
)
EVENTS_SCHEMA = (
    "event_id INTEGER, person_id INTEGER, record_type VARCHAR, name VARCHAR, offence_or_age VARCHAR, "
    "division VARCHAR, previous_status VARCHAR, new_status VARCHAR, event_type VARCHAR, "
    "event_timestamp TIMESTAMP"
)

WANTED = [
    (101, "DAVE EDWARDS", "Murder", "St. James", "2026-01-10", "WANTED"),
    (102, " LEROY   GRAY ", "Assault", "Westmoreland", "2026-01-12", "wanted "),
]
# person_id 101 also exists in the missing register: a different person.
MISSING = [
    (201, "Tiana Williams", "female", 14, "St. Andrew Central", "2026-02-05", "MISSING"),
    (101, "Kim Lee", "Female", 30, "St. Ann", "2026-02-07", "MISSING"),
]
EVENTS = [
    # Arrival order deliberately differs from time order.
    (
        3,
        201,
        "MISSING",
        "Tiana Williams",
        "14",
        "St. Andrew Central",
        "MISSING",
        "LOCATED_SAFE",
        "UPDATE",
        "2026-03-04 11:00",
    ),
    (1, 101, "WANTED", "DAVE EDWARDS", "Murder", "St. James", "WANTED", "APPREHENDED", "UPDATE", "2026-03-01 09:30"),
    (1, 101, "WANTED", "DAVE EDWARDS", "Murder", "St. James", "WANTED", "APPREHENDED", "UPDATE", "2026-03-01 09:30"),
    # New person via CDC, then a division transfer with no status change (still a new version).
    (2, 108, "WANTED", "SAMUEL BROWN", "Murder", "Kingston Central", "NONE", "WANTED", "INSERT", "2026-03-05 16:45"),
    (4, 108, "WANTED", "SAMUEL BROWN", "Murder", "Kingston Western", "WANTED", "WANTED", "UPDATE", "2026-03-06 10:00"),
    # No-op: status unchanged and every other field empty (carried forward).
    (5, 102, "WANTED", None, None, None, "WANTED", "WANTED", "UPDATE", "2026-03-07 10:00"),
]


def write_persons(path, wanted=WANTED, missing=MISSING, events=EVENTS):
    if path.exists():
        path.unlink()
    with duckdb.connect(str(path)) as c:
        for table, schema, rows in (
            ("raw_wanted_persons", WANTED_SCHEMA, wanted),
            ("raw_missing_persons", MISSING_SCHEMA, missing),
            ("cdc_person_status_events", EVENTS_SCHEMA, events),
        ):
            c.execute(f"CREATE TABLE {table} ({schema})")
            if rows:
                c.executemany(f"INSERT INTO {table} VALUES ({', '.join('?' * len(rows[0]))})", rows)


def write_raw(raw_dir, fines=MESSY_FINES, crime=None, persons=None):
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / CSV_FILE).write_text(fines, encoding="utf-8")
    (raw_dir / JSON_FILE).write_text(json.dumps(CRIME_DOC if crime is None else crime), encoding="utf-8")
    if persons is not None or not (raw_dir / DB_FILE).exists():
        write_persons(raw_dir / DB_FILE, **(persons or {}))

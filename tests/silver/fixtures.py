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
    division(" Kingston  Central ", (10, 10, 4), (5, 10, 9), "-25.0%"),   # 20 -> 15
    division("St. Ann", (4, 4, 1), (6, 6, 0), "+50.0%"),                  # 8 -> 12
]


def write_raw(raw_dir, fines=MESSY_FINES, crime=None):
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / CSV_FILE).write_text(fines, encoding="utf-8")
    (raw_dir / JSON_FILE).write_text(json.dumps(CRIME_DOC if crime is None else crime), encoding="utf-8")
    if not (raw_dir / DB_FILE).exists():
        with duckdb.connect(str(raw_dir / DB_FILE)) as c:
            for table in ("raw_wanted_persons", "raw_missing_persons", "cdc_person_status_events"):
                c.execute(f"CREATE TABLE {table} (person_id INTEGER, status VARCHAR)")

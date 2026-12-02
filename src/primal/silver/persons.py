"""s_person_history: CDC status events applied as SCD Type 2 history.

One row per version of a person's record:
  * Starting state comes from the raw wanted/missing tables; valid_from is the date the
    person was listed/reported (midnight, so dates and event timestamps compare alike).
  * Each CDC event closes the open version at event_timestamp and opens the next.
  * An INSERT event (previous_status 'NONE') creates a person who has no starting row;
    'NONE' is not a state the person was ever in, so it gets no history row.
  * Intervals are half-open: a version is valid for valid_from <= t < valid_to. The current
    version has valid_to NULL and is_current TRUE, so consecutive versions never overlap.
  * Events are applied in event_timestamp order (event_id breaks ties), not arrival order.
  * A replayed event, or an UPDATE that changes nothing, does not create a version.
  * Fields an event leaves empty keep the person's last known value.

A person is identified by (record_type, person_id): the wanted and missing registers
number people independently, so the same person_id may exist in both.
"""

from primal.db import quote
from primal.silver.common import latest_snapshot, resolve_columns, run_checks

WANTED, MISSING, EVENTS = "b_raw_wanted_persons", "b_raw_missing_persons", "b_cdc_person_status_events"
TABLE = "s_person_history"
RECORD_TYPES = ("WANTED", "MISSING")
EVENT_TYPES = ("INSERT", "UPDATE")
ATTRIBUTES = ("person_name", "gender", "age", "offence", "division")
PERSON = "PARTITION BY record_type, person_id"
TIMELINE = f"{PERSON} ORDER BY valid_from, seq, change_event_id"


def _sql_list(values):
    return ", ".join(repr(v) for v in values)


def build(connection, bronze, silver):
    wanted, missing, events = (latest_snapshot(connection, bronze, t) for t in (WANTED, MISSING, EVENTS))
    w = resolve_columns(
        connection, bronze, WANTED, ["person_id", "name", "offence", "division", "date_listed", "status"]
    )
    m = resolve_columns(
        connection, bronze, MISSING, ["person_id", "name", "gender", "age", "division", "date_reported", "status"]
    )
    e = resolve_columns(
        connection,
        bronze,
        EVENTS,
        [
            "event_id",
            "person_id",
            "record_type",
            "name",
            "offence_or_age",
            "division",
            "previous_status",
            "new_status",
            "event_type",
            "event_timestamp",
        ],
    )
    rt = f"upper(clean_text({e['record_type']}))"

    # Step 1: every change, starting states and events alike, as one stream of rows.
    connection.execute(f"""
        CREATE OR REPLACE TEMP TABLE _person_changes AS
        SELECT 'WANTED' AS record_type, parse_int({w["person_id"]}) AS person_id,
               clean_text({w["name"]}) AS person_name, CAST(NULL AS VARCHAR) AS gender, CAST(NULL AS BIGINT) AS age,
               clean_text({w["offence"]}) AS offence, clean_text({w["division"]}) AS division,
               upper(clean_text({w["status"]})) AS status, CAST(NULL AS VARCHAR) AS previous_status,
               TRY_CAST(clean_text({w["date_listed"]}) AS TIMESTAMP) AS valid_from,
               'INITIAL_LOAD' AS change_type, CAST(NULL AS BIGINT) AS change_event_id, 0 AS seq,
               FALSE AS age_unparseable, source_filename
        FROM {wanted}
        UNION ALL BY NAME
        SELECT 'MISSING' AS record_type, parse_int({m["person_id"]}) AS person_id,
               clean_text({m["name"]}) AS person_name, lower(clean_text({m["gender"]})) AS gender,
               parse_int({m["age"]}) AS age, CAST(NULL AS VARCHAR) AS offence, clean_text({m["division"]}) AS division,
               upper(clean_text({m["status"]})) AS status, CAST(NULL AS VARCHAR) AS previous_status,
               TRY_CAST(clean_text({m["date_reported"]}) AS TIMESTAMP) AS valid_from,
               'INITIAL_LOAD' AS change_type, CAST(NULL AS BIGINT) AS change_event_id, 0 AS seq,
               clean_text({m["age"]}) IS NOT NULL AND parse_int({m["age"]}) IS NULL AS age_unparseable, source_filename
        FROM {missing}
        UNION ALL BY NAME
        SELECT DISTINCT  -- an exactly replayed event is one change, not two
               {rt} AS record_type, parse_int({e["person_id"]}) AS person_id,
               clean_text({e["name"]}) AS person_name, CAST(NULL AS VARCHAR) AS gender,
               -- offence_or_age means offence for WANTED rows and age for MISSING rows.
               CASE WHEN {rt} = 'MISSING' THEN parse_int({e["offence_or_age"]}) END AS age,
               CASE WHEN {rt} = 'WANTED' THEN clean_text({e["offence_or_age"]}) END AS offence,
               clean_text({e["division"]}) AS division,
               upper(clean_text({e["new_status"]})) AS status,
               upper(clean_text({e["previous_status"]})) AS previous_status,
               TRY_CAST(clean_text({e["event_timestamp"]}) AS TIMESTAMP) AS valid_from,
               upper(clean_text({e["event_type"]})) AS change_type, parse_int({e["event_id"]}) AS change_event_id,
               1 AS seq,
               {rt} = 'MISSING' AND clean_text({e["offence_or_age"]}) IS NOT NULL
                 AND parse_int({e["offence_or_age"]}) IS NULL AS age_unparseable,
               source_filename
        FROM {events}
    """)

    # Step 2: order each person's changes; carry forward fields an event left empty.
    carried = ", ".join(f"coalesce({a}, last_value({a} IGNORE NULLS) OVER before) AS {a}" for a in ATTRIBUTES)
    connection.execute(f"""
        CREATE OR REPLACE TEMP TABLE _person_timeline AS
        SELECT * REPLACE ({carried}),
               row_number() OVER timeline AS position,
               lag(status) OVER timeline AS prior_status,
               min(CASE WHEN change_type = 'INITIAL_LOAD' THEN valid_from END) OVER ({PERSON}) AS initial_from
        FROM _person_changes
        WINDOW timeline AS ({TIMELINE}),
               before AS ({TIMELINE} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
    """)

    # Step 3: a version exists only where something changed; LEAD closes each version.
    unchanged = " AND ".join(f"{c} IS NOT DISTINCT FROM lag({c}) OVER timeline" for c in ("status", *ATTRIBUTES))
    target = f"{quote(silver)}.{quote(TABLE)}"
    connection.execute(f"""
        CREATE OR REPLACE TABLE {target} AS
        WITH flagged AS (
          SELECT *, position > 1 AND {unchanged} AS is_noop FROM _person_timeline WINDOW timeline AS ({TIMELINE})
        ),
        versions AS (
          SELECT *, lead(valid_from) OVER timeline AS valid_to
          FROM flagged WHERE NOT is_noop WINDOW timeline AS ({TIMELINE})
        )
        SELECT record_type || '-' || person_id AS person_key, person_id, record_type,
               person_name, upper(person_name) AS person_name_key, gender, age, offence, division,
               status AS current_status, valid_from, valid_to, valid_to IS NULL AS is_current,
               row_number() OVER timeline AS version, change_type, change_event_id, source_filename
        FROM versions
        WINDOW timeline AS ({TIMELINE})
        ORDER BY record_type, person_id, valid_from
    """)

    is_event = "change_type <> 'INITIAL_LOAD'"
    checks = run_checks(
        connection,
        {
            # Input contract
            "missing_keys_or_timestamps": f"""SELECT count(*) FROM _person_changes WHERE person_id IS NULL
            OR record_type IS NULL OR valid_from IS NULL OR ({is_event} AND change_event_id IS NULL)""",
            "missing_starting_name_or_status": """SELECT count(*) FROM _person_changes
            WHERE change_type = 'INITIAL_LOAD' AND (person_name IS NULL OR status IS NULL)""",
            "missing_event_status": f"SELECT count(*) FROM _person_changes WHERE {is_event} AND status IS NULL",
            "unknown_record_types": f"""SELECT count(*) FROM _person_changes
            WHERE record_type NOT IN ({_sql_list(RECORD_TYPES)})""",
            "unsupported_event_types": f"""SELECT count(*) FROM _person_changes
            WHERE {is_event} AND change_type NOT IN ({_sql_list(EVENT_TYPES)})""",
            "unparseable_age": "SELECT count(*) FROM _person_changes WHERE age_unparseable",
            "duplicate_starting_persons": """SELECT count(*) - count(DISTINCT (record_type, person_id))
            FROM _person_changes WHERE change_type = 'INITIAL_LOAD'""",
            "conflicting_event_ids": f"""SELECT count(*) - count(DISTINCT change_event_id)
            FROM _person_changes WHERE {is_event}""",
            # CDC consistency: each event must follow from the state before it.
            "insert_for_existing_person": """SELECT count(*) FROM _person_timeline
            WHERE change_type = 'INSERT' AND position > 1""",
            "update_without_prior_state": """SELECT count(*) FROM _person_timeline
            WHERE change_type = 'UPDATE' AND position = 1""",
            "previous_status_mismatch": """SELECT count(*) FROM _person_timeline
            WHERE (change_type = 'UPDATE' AND previous_status IS DISTINCT FROM prior_status)
               OR (change_type = 'INSERT' AND coalesce(previous_status, 'NONE') <> 'NONE')""",
            "event_before_starting_state": f"""SELECT count(*) FROM _person_timeline
            WHERE {is_event} AND valid_from < initial_from""",
            # SCD Type 2 invariants on the output
            "multiple_current_versions": f"""SELECT count(*) FROM (
            SELECT person_key FROM {target} WHERE is_current GROUP BY 1 HAVING count(*) > 1)""",
            "persons_without_current_version": f"""SELECT count(*) FROM (
            SELECT person_key FROM {target} GROUP BY 1 HAVING count(*) FILTER (WHERE is_current) = 0)""",
            "non_positive_intervals": f"SELECT count(*) FROM {target} WHERE valid_to <= valid_from",
            "timeline_gaps_or_overlaps": f"""SELECT count(*) FROM (
            SELECT valid_to, lead(valid_from) OVER (PARTITION BY person_key ORDER BY valid_from) AS next_from
            FROM {target}) WHERE next_from IS NOT NULL AND valid_to IS DISTINCT FROM next_from""",
        },
    )
    summary = connection.execute(f"""SELECT count(*), count(DISTINCT person_key), count(*) FILTER (WHERE is_current),
        count(*) FILTER (WHERE change_type <> 'INITIAL_LOAD') FROM {target}""").fetchone()
    events_received = connection.execute(f"SELECT count(*) FROM {events}").fetchone()[0]
    connection.execute("DROP TABLE _person_timeline")
    connection.execute("DROP TABLE _person_changes")
    return [
        {
            "table": TABLE,
            "rows": summary[0],
            "persons": summary[1],
            "current_rows": summary[2],
            "events": {"received": events_received, "applied": summary[3], "ignored": events_received - summary[3]},
            "checks": checks,
        }
    ]

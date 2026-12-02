"""Group 01 executive app for the JCF medallion warehouse.

Bronze inspects raw landed rows and audit timestamps. Silver looks up SCD Type 2
person history by name or division. Gold shows rankings, fine trends, and KPIs.
The app only reads DuckDB.

    uv run streamlit run group01_jcf_analytics_app.py
"""

import os
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import streamlit as st

from primal.bronze.audit import audit
from primal.bronze.sources import MANIFEST_TABLE, TABLES
from primal.config import DEFAULT_GROUP, default_database
from primal.db import layer_schema, quote
from primal.gold.analytics import crime_rankings, fine_trends, resolution_metrics

BRONZE_TABLES = (*TABLES, MANIFEST_TABLE)
STATES = ("All", "Active", "Expired")
HISTORY_COLUMNS = (
    "person_name",
    "record_type",
    "division",
    "current_status",
    "valid_from",
    "valid_to",
    "is_current",
    "version",
    "change_type",
    "offence",
    "gender",
    "age",
)


def _connect(database):
    path = Path(database)
    if not path.is_file():
        raise ValueError(
            f"Database not found: {path}. Run `primal bronze ingest`, then `primal silver build` "
            "and `primal gold build`."
        )
    return duckdb.connect(str(path), read_only=True)


def _cells(row):
    """Make JSON and other nested values displayable without changing scalars."""
    cleaned = {}
    for key, value in row.items():
        if value is None or isinstance(value, (str, int, float, bool, Decimal, datetime, date)):
            cleaned[key] = value
        else:
            cleaned[key] = str(value)
    return cleaned


def _rows(connection, sql, params=()):
    cursor = connection.execute(sql, list(params))
    names = [column[0] for column in cursor.description]
    return [_cells(dict(zip(names, row, strict=True))) for row in cursor.fetchall()]


def _require_table(connection, schema, table, command):
    found = connection.execute(
        """
        SELECT 1 FROM information_schema.tables
        WHERE table_schema = ? AND table_name = ?
        """,
        [schema, table],
    ).fetchone()
    if not found:
        raise ValueError(f"{schema}.{table} was not found. Run `{command}` first.")


def bronze_summary(database, group):
    """Audit counts plus the ingestion manifest."""
    result = audit(database, group)
    schema = layer_schema(group, "bronze")
    with _connect(database) as connection:
        result["manifest"] = _rows(
            connection,
            f"""
            SELECT source_filename, table_name, row_count, ingested_at
            FROM {quote(schema)}.{quote(MANIFEST_TABLE)}
            ORDER BY ingested_at, table_name
            """,
        )
    return result


def bronze_records(database, group, table, limit=100):
    """Return a bounded raw preview. Table names must be on the Bronze allowlist."""
    if table not in BRONZE_TABLES:
        raise ValueError(f"Unknown Bronze table {table!r}.")
    limit = max(1, min(int(limit), 500))
    schema = layer_schema(group, "bronze")
    with _connect(database) as connection:
        _require_table(connection, schema, table, "primal bronze ingest")
        return _rows(
            connection,
            f"SELECT * FROM {quote(schema)}.{quote(table)} ORDER BY ingested_at LIMIT ?",
            [limit],
        )


def silver_divisions(database, group):
    schema = layer_schema(group, "silver")
    with _connect(database) as connection:
        _require_table(connection, schema, "s_person_history", "primal silver build")
        rows = _rows(
            connection,
            f"""
            SELECT DISTINCT division
            FROM {quote(schema)}.s_person_history
            WHERE division IS NOT NULL
            ORDER BY division
            """,
        )
    return [row["division"] for row in rows]


def silver_history(database, group, name="", division="All", state="All"):
    """SCD Type 2 versions, filtered by name, division, and active or expired state."""
    if state not in STATES:
        raise ValueError(f"Unknown record state {state!r}.")
    schema = layer_schema(group, "silver")
    clauses = ["TRUE"]
    params = []
    if name.strip():
        clauses.append("person_name_key LIKE '%' || ? || '%'")
        params.append(name.strip().upper())
    if division and division != "All":
        clauses.append("division = ?")
        params.append(division)
    if state == "Active":
        clauses.append("is_current")
    elif state == "Expired":
        clauses.append("NOT is_current")
    columns = ", ".join(HISTORY_COLUMNS)
    with _connect(database) as connection:
        _require_table(connection, schema, "s_person_history", "primal silver build")
        return _rows(
            connection,
            f"""
            SELECT {columns}
            FROM {quote(schema)}.s_person_history
            WHERE {" AND ".join(clauses)}
            ORDER BY person_name, record_type, valid_from
            """,
            params,
        )


def _kpis(rankings, fines, resolution):
    latest_year = max((row["year"] for row in rankings), default=None)
    murder = [row for row in rankings if row["year"] == latest_year and row["crime_category"] == "murder"]
    leader = min(murder, key=lambda row: (row["division_rank"], row["division"]), default=None)
    wanted = [row for row in resolution if row["record_type"] == "WANTED"]
    wanted_people = sum(row["total_people"] for row in wanted)
    apprehended = sum(row["apprehended_people"] for row in wanted)
    people = sum(row["total_people"] for row in resolution)
    resolved = sum(row["resolved_people"] for row in resolution)
    return {
        "latest_year": latest_year,
        "murder_leader": None if leader is None else leader["division"],
        "murder_leader_count": None if leader is None else leader["incident_count"],
        "cumulative_fines_jmd": None if not fines else fines[-1]["cumulative_fines_jmd"],
        "wanted_people": wanted_people,
        "wanted_apprehension_pct": None if not wanted_people else round(apprehended * 100 / wanted_people, 2),
        "tracked_people": people,
        "resolution_pct": None if not people else round(resolved * 100 / people, 2),
    }


def gold_snapshot(database, group):
    """Rankings, fine windows, resolution rates, and the KPI cards derived from them."""
    schema = layer_schema(group, "gold")
    with _connect(database) as connection:
        _require_table(connection, schema, "fact_crime_category", "primal gold build")
        _require_table(connection, schema, "fact_fine_tier", "primal gold build")
        _require_table(connection, schema, "fact_person_status_history", "primal gold build")
        rankings = crime_rankings(connection, schema)
        fines = fine_trends(connection, schema)
        resolution = resolution_metrics(connection, schema)
    return {
        "crime_rankings": rankings,
        "fine_trends": fines,
        "resolution_metrics": resolution,
        "kpis": _kpis(rankings, fines, resolution),
    }


def _money(value):
    if value is None:
        return "—"
    return f"J${float(value):,.2f}"


def _percent(value):
    if value is None:
        return "—"
    return f"{float(value):.2f}%"


def _resolve_database(database):
    """Resolve a warehouse path from the project root, not the process working directory."""
    path = Path(database)
    if path.is_absolute():
        return path
    return Path(__file__).resolve().parent / path


def _defaults():
    group = os.environ.get("PRIMAL_GROUP", DEFAULT_GROUP)
    database = os.environ.get("PRIMAL_DATABASE")
    if "group" in st.query_params:
        group = st.query_params["group"]
    if "database" in st.query_params:
        database = st.query_params["database"]
    path = Path(database) if database else default_database(group)
    return group, _resolve_database(path)


def _sidebar():
    group_default, database_default = _defaults()
    st.sidebar.header("Warehouse")
    group = st.sidebar.text_input("Group", value=group_default)
    database = _resolve_database(st.sidebar.text_input("Database", value=str(database_default)))
    st.sidebar.caption("Read only. Rebuild layers with the `primal` commands, then refresh.")
    if st.sidebar.button("Refresh"):
        st.cache_data.clear()
    return group, database


def _guard(action):
    try:
        return True, action()
    except ValueError as exc:
        st.error(str(exc))
        return False, None


def render_bronze(database, group):
    st.subheader("Raw landing and audit")
    st.caption("Source values are unchanged. Every staged row carries ingested_at and source_filename.")
    ok, summary = _guard(lambda: bronze_summary(database, group))
    if not ok:
        return
    total_rows = sum(table["row_count"] for table in summary["tables"])
    passed = sum(1 for table in summary["tables"] if table["passed"])
    first, second, third = st.columns(3)
    first.metric("Audit", "Pass" if summary["passed"] else "Fail")
    second.metric("Tables passed", f"{passed}/{len(summary['tables'])}")
    third.metric("Landed rows", f"{total_rows:,}")
    st.dataframe(summary["tables"], width="stretch", hide_index=True)
    st.markdown("**Ingestion manifest**")
    st.dataframe(summary["manifest"], width="stretch", hide_index=True)
    table = st.selectbox("Raw table", BRONZE_TABLES)
    limit = st.slider("Rows to preview", min_value=5, max_value=500, value=50, step=5)
    ok, records = _guard(lambda: bronze_records(database, group, table, limit))
    if ok:
        st.dataframe(records, width="stretch", hide_index=True)


def render_silver(database, group):
    st.subheader("CDC status history")
    st.caption("Active rows are the current SCD Type 2 version. Expired rows are closed history.")
    ok, divisions = _guard(lambda: silver_divisions(database, group))
    if not ok:
        return
    name_col, division_col, state_col = st.columns(3)
    name = name_col.text_input("Person name", placeholder="Edwards")
    division = division_col.selectbox("Division", ["All", *divisions])
    state = state_col.radio("Record state", STATES, horizontal=True)
    ok, history = _guard(lambda: silver_history(database, group, name, division, state))
    if not ok:
        return
    visible = [{**row, "record_state": "Active" if row["is_current"] else "Expired"} for row in history]
    active = sum(row["is_current"] for row in history)
    expired = len(history) - active
    first, second, third = st.columns(3)
    first.metric("Versions", f"{len(history):,}")
    second.metric("Active", f"{active:,}")
    third.metric("Expired", f"{expired:,}")
    st.bar_chart(
        [{"record_state": "Active", "versions": active}, {"record_state": "Expired", "versions": expired}],
        x="record_state",
        y="versions",
    )
    if not visible:
        st.info("No history rows match these filters.")
        return
    st.dataframe(visible, width="stretch", hide_index=True)


def render_gold(database, group):
    st.subheader("Operational analytics")
    st.caption("Rankings, running fines, and current apprehension and resolution rates.")
    ok, snapshot = _guard(lambda: gold_snapshot(database, group))
    if not ok:
        return
    kpis = snapshot["kpis"]
    leader = kpis["murder_leader"] or "—"
    count = "" if kpis["murder_leader_count"] is None else f" ({kpis['murder_leader_count']})"
    top = st.columns(2)
    bottom = st.columns(2)
    top[0].metric(f"Murder leader {kpis['latest_year'] or ''}".strip(), f"{leader}{count}")
    top[1].metric("Wanted apprehension", _percent(kpis["wanted_apprehension_pct"]))
    bottom[0].metric("Case resolution", _percent(kpis["resolution_pct"]))
    bottom[1].metric("Cumulative fines", _money(kpis["cumulative_fines_jmd"]))

    rankings = snapshot["crime_rankings"]
    years = sorted({row["year"] for row in rankings})
    categories = sorted({row["crime_category"] for row in rankings})
    year_col, category_col = st.columns(2)
    year = year_col.selectbox("Year", years, index=len(years) - 1 if years else 0)
    category = category_col.selectbox(
        "Crime category",
        categories,
        index=categories.index("murder") if "murder" in categories else 0,
    )
    selected = [row for row in rankings if row["year"] == year and row["crime_category"] == category]
    st.markdown("**Division ranking**")
    st.dataframe(selected, width="stretch", hide_index=True)
    if selected:
        st.bar_chart(
            [{"division": row["division"], "incidents": row["incident_count"]} for row in selected],
            x="division",
            y="incidents",
            horizontal=True,
        )

    st.markdown("**Fine escalation**")
    fines = [
        {
            "penalty_tier": int(row["penalty_tier"]),
            "fine_amount_jmd": float(row["fine_amount_jmd"]),
            "cumulative_fines_jmd": float(row["cumulative_fines_jmd"]),
            "three_offence_average_jmd": float(row["three_offence_average_jmd"]),
        }
        for row in snapshot["fine_trends"]
    ]
    if fines:
        # Separate charts: the running total grows to hundreds of thousands, which would
        # flatten the per-offence lines if they shared one axis.
        running, moving = st.columns(2)
        running.caption("Running total of fines (J$)")
        running.area_chart(fines, x="penalty_tier", y="cumulative_fines_jmd")
        moving.caption("Fine per offence vs 3-offence moving average (J$)")
        moving.line_chart(fines, x="penalty_tier", y=["fine_amount_jmd", "three_offence_average_jmd"])
    st.dataframe(snapshot["fine_trends"], width="stretch", hide_index=True)

    st.markdown("**Apprehension and resolution**")
    st.dataframe(snapshot["resolution_metrics"], width="stretch", hide_index=True)


def main():
    st.set_page_config(page_title="JCF Medallion Analytics", layout="wide")
    group, database = _sidebar()
    st.title("JCF Medallion Analytics")
    st.caption(f"{group}  ·  Bronze landing, Silver history, Gold operations")
    bronze_tab, silver_tab, gold_tab = st.tabs(["Bronze", "Silver", "Gold"])
    with bronze_tab:
        render_bronze(database, group)
    with silver_tab:
        render_silver(database, group)
    with gold_tab:
        render_gold(database, group)


if __name__ == "__main__":
    main()

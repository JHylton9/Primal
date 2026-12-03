"""Group 01 executive app for the JCF medallion warehouse.

Bronze inspects raw landed rows and audit timestamps. Silver looks up SCD Type 2
person history by name or division. Gold shows rankings, fine trends, and KPIs.
The app only reads DuckDB.

    uv run streamlit run group01_jcf_analytics_app.py
"""

import csv
import io
import os
from datetime import date, datetime
from decimal import Decimal
from html import escape
from pathlib import Path

import altair as alt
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


def last_loaded(database, group):
    """When raw data was last loaded (latest Bronze manifest entry), or None if unknown."""
    schema = layer_schema(group, "bronze")
    try:
        with _connect(database) as connection:
            return connection.execute(
                f"SELECT max(ingested_at) FROM {quote(schema)}.{quote(MANIFEST_TABLE)}"
            ).fetchone()[0]
    except (ValueError, duckdb.Error):
        return None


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


def _headline_percent(value):
    """25.0 -> '25%', 30.77 -> '30.8%': a headline needs one glance, not two decimals."""
    if value is None:
        return "—"
    return f"{float(value):.1f}".removesuffix(".0") + "%"


def _headline_money(value):
    return "—" if value is None else f"J${float(value):,.0f}"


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


# Colours repeat .streamlit/config.toml; the CSS only styles what the theme cannot reach.
GOLD, BLUE, RULE, PANEL, MUTED = "#E0B03C", "#5AA2EC", "#22344F", "#142338", "#93A4BD"

STYLE = f"""
<style>
.jcf-head {{ border-left: 4px solid {GOLD}; padding: 0.1rem 0 0.1rem 1rem; margin: 0 0 1.75rem; }}
.jcf-head h1 {{
  font-family: "Barlow Semi Condensed", sans-serif; font-weight: 700; font-size: 2.6rem;
  line-height: 1.05; letter-spacing: 0.005em; margin: 0; padding: 0;
}}
.jcf-head p {{ color: {MUTED}; margin: 0.4rem 0 0; max-width: 62ch; }}
.jcf-head .jcf-fresh {{ font-size: 0.85rem; margin-top: 0.3rem; }}
.kpi-band {{
  display: grid; grid-template-columns: repeat(auto-fit, minmax(13rem, 1fr)); gap: 1px;
  background: {RULE}; border: 1px solid {RULE}; border-radius: 6px; overflow: hidden; margin: 0.5rem 0 2rem;
}}
.kpi {{ background: {PANEL}; padding: 1.1rem 1.25rem 1.2rem; }}
.kpi-value {{
  font-family: "Barlow Semi Condensed", sans-serif; font-weight: 600; font-size: 2.75rem;
  line-height: 1; color: {GOLD}; font-variant-numeric: tabular-nums;
}}
.kpi-label {{ margin-top: 0.55rem; font-size: 0.95rem; }}
.kpi-note {{ margin-top: 0.2rem; font-size: 0.82rem; color: {MUTED}; }}
</style>
"""


def _header(group, loaded_at=None):
    st.markdown(STYLE, unsafe_allow_html=True)
    freshness = (
        f"Data last loaded {loaded_at:%d %B %Y at %H:%M} UTC."
        if loaded_at
        else "No data loaded yet. Run <code>uv run primal run</code>."
    )
    st.markdown(
        f"""<header class="jcf-head"><h1>JCF Medallion Analytics</h1>
        <p>Raw landing, case status history and crime analytics for {escape(group)},
        read directly from the warehouse.</p>
        <p class="jcf-fresh">{freshness}</p></header>""",
        unsafe_allow_html=True,
    )


def _kpi_band(items):
    """The duty board: one band of headline figures, each with a plain-language label."""
    cells = "".join(
        f'<div class="kpi"><div class="kpi-value">{escape(value)}</div>'
        f'<div class="kpi-label">{escape(label)}</div><div class="kpi-note">{escape(note)}</div></div>'
        for value, label, note in items
    )
    st.markdown(f'<section class="kpi-band" aria-label="Key figures">{cells}</section>', unsafe_allow_html=True)


def _columns(**labels):
    """Plain-language headers for st.dataframe; columns not listed keep their name."""
    config = {}
    for name, label in labels.items():
        if isinstance(label, tuple):
            label, kind, fmt, *width = label
            config[name] = kind(label, format=fmt, width=width[0] if width else None)
        else:
            config[name] = st.column_config.Column(label)
    return config


def _status_timeline(history):
    """One bar per SCD Type 2 version: expired history in slate, the active version in gold."""
    today = datetime.now()
    rows = [
        {
            "Person": f"{row['person_name']} ({row['record_type'].lower()})",
            "Status": row["current_status"],
            "State": "Active" if row["is_current"] else "Expired",
            # ISO text: the chart spec is JSON, which has no datetime type.
            "From": row["valid_from"].isoformat(),
            "To": (row["valid_to"] or today).isoformat(),
            "Ends": "still open" if row["valid_to"] is None else row["valid_to"].strftime("%Y-%m-%d %H:%M"),
        }
        for row in history
    ]
    people = len({row["Person"] for row in rows})
    bars = (
        alt.Chart(alt.Data(values=rows))
        .mark_bar(height=14, cornerRadius=2)
        .encode(
            y=alt.Y(
                "Person:N", title=None, sort=alt.EncodingSortField("From", op="min"), axis=alt.Axis(labelLimit=260)
            ),
            x=alt.X("From:T", title=None),
            x2="To:T",
            color=alt.Color(
                "State:N",
                scale=alt.Scale(domain=["Active", "Expired"], range=[GOLD, "#4A5F7E"]),
                legend=alt.Legend(title=None, orient="top"),
            ),
            tooltip=["Person:N", "Status:N", "State:N", alt.Tooltip("From:T", format="%Y-%m-%d %H:%M"), "Ends:N"],
        )
    )
    # Dark text on gold, light text on slate, so every label stays readable.
    labels = bars.mark_text(align="left", dx=4, fontSize=11).encode(
        text="Status:N",
        color=alt.condition(alt.datum.State == "Active", alt.value("#0D1828"), alt.value("#E6ECF4")),
    )
    st.altair_chart((bars + labels).properties(height=max(120, 30 * people)), width="stretch")


def _download(rows, filename, label):
    """A CSV copy of exactly what the table shows, for spreadsheets and briefings."""
    if not rows:
        return
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    st.download_button(label, buffer.getvalue(), file_name=filename, mime="text/csv")


def _guard(action):
    try:
        return True, action()
    except ValueError as exc:
        st.error(str(exc))
        return False, None


def render_bronze(database, group):
    st.subheader("Raw landing and audit")
    st.caption("Source files exactly as received. Every row records when it was loaded and which file it came from.")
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
    st.subheader("Case status history")
    st.caption(
        "Each status change opens a new version. Active is a person's status today; expired versions are the history."
    )
    ok, divisions = _guard(lambda: silver_divisions(database, group))
    if not ok:
        return
    name_col, division_col, state_col = st.columns(3)
    name = name_col.text_input("Person name", placeholder="e.g. Edwards")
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
    if not visible:
        st.info("No status history matches these filters. Clear the name or choose All divisions.")
        return
    _status_timeline(history)
    st.dataframe(
        visible,
        width="stretch",
        hide_index=True,
        column_order=[
            "person_name",
            "record_type",
            "division",
            "current_status",
            "record_state",
            "valid_from",
            "valid_to",
            "version",
            "change_type",
            "offence",
            "gender",
            "age",
        ],
        column_config=_columns(
            person_name="Name",
            record_type="Register",
            division="Division",
            current_status="Status",
            record_state="State",
            valid_from=("From", st.column_config.DatetimeColumn, "YYYY-MM-DD HH:mm", "medium"),
            valid_to=("To", st.column_config.DatetimeColumn, "YYYY-MM-DD HH:mm", "medium"),
            version="Version",
            change_type="Change",
            offence="Offence",
            gender="Gender",
            age="Age",
        ),
    )


def render_gold(database, group):
    st.subheader("Operational analytics")
    st.caption("Division rankings, fine escalation, and how many cases are resolved today.")
    ok, snapshot = _guard(lambda: gold_snapshot(database, group))
    if not ok:
        return
    kpis = snapshot["kpis"]
    year = kpis["latest_year"] or ""
    _kpi_band(
        [
            (
                "—" if kpis["murder_leader_count"] is None else str(kpis["murder_leader_count"]),
                f"Murders in {kpis['murder_leader'] or 'the leading division'}",
                f"Highest of any division in {year}",
            ),
            (
                _headline_percent(kpis["wanted_apprehension_pct"]),
                "Wanted persons apprehended",
                f"Of {kpis['wanted_people']} people on the wanted list",
            ),
            (
                _headline_percent(kpis["resolution_pct"]),
                "Cases resolved",
                f"Apprehended or located safe, of {kpis['tracked_people']} cases",
            ),
            (
                _headline_money(kpis["cumulative_fines_jmd"]),
                "Total of all scheduled fines",
                "Sum of every offence on the fine schedule",
            ),
        ]
    )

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
    st.dataframe(
        selected,
        width="stretch",
        hide_index=True,
        column_order=[
            "division_rank",
            "division_dense_rank",
            "division",
            "incident_count",
            "prior_year_count",
            "year_over_year_pct_change",
            "division_share_pct",
        ],
        column_config=_columns(
            division_rank="Rank",
            division_dense_rank="Dense rank",
            division="Division",
            incident_count="Incidents",
            prior_year_count="Prior year",
            year_over_year_pct_change=("Change vs prior year", st.column_config.NumberColumn, "%.1f%%"),
            division_share_pct=("Share of total", st.column_config.NumberColumn, "%.1f%%"),
        ),
    )
    _download(selected, f"division_ranking_{category}_{year}.csv", "Download ranking as CSV")
    if selected:
        st.bar_chart(
            [{"Division": row["division"], "Incidents": row["incident_count"]} for row in selected],
            x="Division",
            y="Incidents",
            x_label="",
            y_label=f"{category.replace('_', ' ').capitalize()} incidents, {year}",
            horizontal=True,
            sort="-Incidents",  # ranked, highest first, to match the table
            color=GOLD,
            alt=f"Divisions ranked by {category.replace('_', ' ')} incidents in {year}",
        )

    st.markdown("**Fine escalation**")
    fines = [
        {
            "Penalty tier": int(row["penalty_tier"]),
            "Fine": float(row["fine_amount_jmd"]),
            "Running total": float(row["cumulative_fines_jmd"]),
            "3-offence average": float(row["three_offence_average_jmd"]),
        }
        for row in snapshot["fine_trends"]
    ]
    if fines:
        # Separate charts: the running total grows to hundreds of thousands, which would
        # flatten the per-offence lines if they shared one axis.
        running, moving = st.columns(2)
        running.caption("Running total of fines, lowest tier to highest")
        running.area_chart(
            fines,
            x="Penalty tier",
            y="Running total",
            y_label="J$",
            color=BLUE,
            alt="Running total of scheduled fines by penalty tier",
        )
        moving.caption("Each offence's fine against the 3-offence moving average")
        moving.line_chart(
            fines,
            x="Penalty tier",
            y=["Fine", "3-offence average"],
            y_label="J$",
            color=[BLUE, GOLD],
            alt="Fine per offence and 3-offence moving average by penalty tier",
        )
    money = st.column_config.NumberColumn
    st.dataframe(
        snapshot["fine_trends"],
        width="stretch",
        hide_index=True,
        column_order=[
            "penalty_tier",
            "offence_code",
            "description",
            "fine_amount_jmd",
            "demerit_points",
            "cumulative_fines_jmd",
            "three_offence_average_jmd",
        ],
        column_config=_columns(
            penalty_tier="Tier",
            offence_code="Code",
            description="Offence",
            fine_amount_jmd=("Fine", money, "J$%,.0f"),
            demerit_points="Points",
            cumulative_fines_jmd=("Running total", money, "J$%,.0f"),
            three_offence_average_jmd=("3-offence average", money, "J$%,.0f"),
        ),
    )
    _download(snapshot["fine_trends"], "fine_escalation.csv", "Download fines as CSV")

    st.markdown("**Apprehension and resolution**")
    st.dataframe(
        snapshot["resolution_metrics"],
        width="stretch",
        hide_index=True,
        column_config=_columns(
            division="Division",
            record_type="Register",
            total_people="People",
            apprehended_people="Apprehended",
            resolved_people="Resolved",
            apprehension_pct=("Apprehension rate", st.column_config.NumberColumn, "%.1f%%"),
            resolution_pct=("Resolution rate", st.column_config.NumberColumn, "%.1f%%"),
        ),
    )
    _download(snapshot["resolution_metrics"], "apprehension_and_resolution.csv", "Download resolution as CSV")


def main():
    st.set_page_config(page_title="JCF Medallion Analytics", layout="wide")
    group, database = _sidebar()
    _header(group, last_loaded(database, group))
    bronze_tab, silver_tab, gold_tab = st.tabs(["Bronze: raw landing", "Silver: case history", "Gold: analytics"])
    with bronze_tab:
        render_bronze(database, group)
    with silver_tab:
        render_silver(database, group)
    with gold_tab:
        render_gold(database, group)


if __name__ == "__main__":
    main()

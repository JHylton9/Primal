"""Phase 2 - Silver: cleansing, JSON unnesting, CDC processing and SCD Type 2 history.

Modules (one per Silver table, plus shared rules):
    sanitize.py       cleansing rules as DuckDB macros (currency, whitespace, null tokens)
    common.py         latest-snapshot reads, loose header matching, quality-check runner
    traffic_fines.py  s_traffic_fines
    crime_stats.py    s_division_crime_stats + s_division_crime_totals (unnested JSON)
    persons.py        s_person_history (CDC + SCD Type 2)  [next]
    build.py          orchestrates a full, deterministic Silver rebuild from Bronze
"""

from primal.silver.build import build

__all__ = ["build"]

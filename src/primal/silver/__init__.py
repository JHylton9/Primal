"""Phase 2 - Silver: cleansing, JSON unnesting, CDC processing and SCD Type 2 history.

Planned modules (one per Silver table, plus shared rules):
    sanitize.py       reusable cleansing expressions (currency, whitespace, phantom nulls)
    traffic_fines.py  s_traffic_fines
    crime_stats.py    s_division_crime_stats (unnested JSON)
    persons.py        s_person_history (CDC + SCD Type 2)
    build.py          orchestrates a full, deterministic Silver rebuild from Bronze
"""

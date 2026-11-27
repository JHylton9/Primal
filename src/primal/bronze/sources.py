"""Bronze source contract: the supplied extracts and the tables they land in."""

CSV_FILE = "jcf_traffic_fines.csv"
JSON_FILE = "jcf_division_crime_stats.json"
DB_FILE = "jcf_persons_operational.duckdb"
PERSON_TABLES = ("raw_wanted_persons", "raw_missing_persons", "cdc_person_status_events")
TABLES = ("b_traffic_fines", "b_division_crime_stats", *(f"b_{t}" for t in PERSON_TABLES))
AUDIT_COLUMNS = {"ingested_at", "source_filename"}
MANIFEST_TABLE = "b_ingestion_manifest"

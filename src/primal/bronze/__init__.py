"""Phase 1 - Bronze: immutable, append-only raw landing with lineage metadata."""

from primal.bronze.audit import audit
from primal.bronze.ingest import digest, ingest
from primal.bronze.sources import CSV_FILE, DB_FILE, JSON_FILE, PERSON_TABLES, TABLES

__all__ = ["CSV_FILE", "DB_FILE", "JSON_FILE", "PERSON_TABLES", "TABLES", "audit", "digest", "ingest"]

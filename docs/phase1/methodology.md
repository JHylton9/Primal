# Phase 1 methodology

## Scope

Phase 1 (`src/primal/bronze/`) implements the project brief's Bronze raw landing and audit staging.
The implementation uses Python and SQL with DuckDB for batch ingestion of the
three supplied extracts. Silver cleansing, JSON unnesting, CDC application,
SCD Type 2, Gold analytics and the interactive UI belong to subsequent phases.

The course material informs the design: Unit 1 motivates heterogeneous batch
sources; Unit 2 distinguishes ingestion from cleansing; Unit 3 supplies SQL audit
queries; Unit 4 establishes append-only Bronze and lineage; Unit 5 informs
validation and retry safety. The course guide frames the end-to-end project,
while the assignment brief determines this phase's deliverables.

## Ingestion sequence

1. Validate that the three source files exist and are separate from the destination.
2. Hash the source files and attach the operational database read-only.
3. Begin one transaction in `group01_bronze`.
4. Load CSV strings, the complete nested JSON document and the three source tables.
5. Add the same UTC `ingested_at TIMESTAMP` and input `source_filename VARCHAR`.
6. Append snapshots and record file hashes and row counts in the ingestion manifest.
7. Recheck source hashes, then commit all five tables or roll back the batch.

## Preservation and retry rules

CSV is parsed as comma-delimited UTF-8 text. Headers, leading zeroes, currency,
whitespace, literal `NULL`, duplicates and empty cells remain strings. Blank
records become rows of empty strings. CSV quoting is transport syntax and is
decoded; an optional UTF-8 BOM is treated as an encoding marker. Empty or duplicate
headers and audit-column collisions fail instead of being renamed. Header-only
inputs are accepted and reported with zero rows.

JSON is retained as one complete `raw_document JSON` value, preserving the nested
array structure and original document text. Its Bronze count is a document count,
not a division count. JSON Lines and nonstandard numeric constants are rejected.

Operational table columns, types and values are copied directly from source
schema `main`. Source constraints and indexes are not copied, allowing historical
snapshots to contain repeated source records. CDC events are landed without
applying status changes. A schema change fails without altering existing snapshots.

The manifest key `(source_filename, source_sha256, table_name)` skips an identical
input on retry. A changed file appends its complete snapshot. A changed operational
database appends all three operational tables. This provides file-level retry
safety; it does not perform record deduplication or incremental CDC.

The source database must be closed/checkpointed; an existing WAL is rejected.
Hash checks detect file changes during ingestion. Pipeline writes are append-only;
direct database write access can still modify stored tables. Raw extracts and
generated artifacts are excluded from version control.

## Validation

The audit reports counts and latest ingestion times required by the brief's
Bronze query suite, extending the checks to all five tables. It also verifies audit
column types, populated metadata and reconciliation against manifest row counts.
The audit itself is not a row-level content comparison. Separate verification of
the supplied extracts compares CSV values, exact JSON text and every operational
row against the landed data, including duplicate multiplicity.

Eight automated tests exercise preservation, retry safety, snapshot appends,
schema-drift rejection, malformed inputs, rollback, empty source tables and CLI
exit codes. Tests create and remove temporary fixtures. Official-source results
are recorded in [Group 01 verification](group01_bronze_verification.md).

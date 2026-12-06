-- Upgrade script for pg_lake_table from 3.7 to 3.8

-- Number of NULL values of the column in the data file. NULL means unknown,
-- which is the case for every file written before this column existed.
ALTER TABLE lake_table.data_file_column_stats ADD COLUMN null_count bigint;

-- Tables served by an external query engine, a server that speaks the
-- PostgreSQL wire protocol and runs DuckDB SQL (docs/external-query-engines.md).
-- No role gets USAGE on the wrapper, so only superusers create its servers.
CREATE FUNCTION pg_lake_remote_validator(text[], oid)
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT;

CREATE FOREIGN DATA WRAPPER pg_lake_remote
  HANDLER pg_lake_table_handler
  VALIDATOR pg_lake_remote_validator;

-- Recover missing null counts for one existing Iceberg data file.
CREATE FUNCTION lake_table.backfill_null_counts(regclass, text)
RETURNS integer
AS 'MODULE_PATHNAME', 'pg_lake_backfill_null_counts'
LANGUAGE C STRICT;

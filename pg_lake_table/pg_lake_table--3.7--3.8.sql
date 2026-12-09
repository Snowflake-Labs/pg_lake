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

-- The connections that a backend keeps to external query engines, as
-- postgres_fdw_get_connections() and postgres_fdw_disconnect() for postgres_fdw.
CREATE FUNCTION pg_lake_remote_get_connections(OUT server_name text,
                                               OUT user_name text,
                                               OUT valid boolean,
                                               OUT in_use boolean)
RETURNS SETOF record
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT PARALLEL RESTRICTED;

CREATE FUNCTION pg_lake_remote_disconnect(server_name text)
RETURNS boolean
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT PARALLEL RESTRICTED;

CREATE FUNCTION pg_lake_remote_disconnect_all()
RETURNS boolean
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT PARALLEL RESTRICTED;

-- Sets how many rows the scans of a pg_lake table return until the end of
-- the transaction, so the planner sizes them; a NULL row count removes it.
CREATE FUNCTION pg_lake_set_scan_row_estimate(relation regclass, row_count bigint)
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C;

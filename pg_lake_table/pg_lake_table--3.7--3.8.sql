-- Upgrade script for pg_lake_table from 3.7 to 3.8

-- Sets how many rows the scans of a pg_lake table return until the end of
-- the transaction, so the planner sizes them; a NULL row count removes it.
CREATE FUNCTION pg_lake_set_scan_row_estimate(relation regclass, row_count bigint)
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C;

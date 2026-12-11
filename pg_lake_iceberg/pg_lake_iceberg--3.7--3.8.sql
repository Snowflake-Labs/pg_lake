-- Upgrade script for pg_lake_iceberg from 3.7 to 3.8

/*
 * Tables of an iceberg_catalog server are now unmanaged unless the server
 * has managed 'true'. Servers created before keep managed tables.
 */
DO $$
DECLARE
  server_name name;
BEGIN
  FOR server_name IN
    SELECT srv.srvname
    FROM pg_foreign_server srv
    JOIN pg_foreign_data_wrapper fdw ON fdw.oid = srv.srvfdw
    WHERE fdw.fdwname = 'iceberg_catalog'
      AND NOT EXISTS (
        SELECT 1 FROM pg_depend dep
        WHERE dep.classid = 'pg_foreign_server'::regclass
          AND dep.objid = srv.oid
          AND dep.deptype = 'e')
      AND NOT EXISTS (
        SELECT 1 FROM pg_options_to_table(srv.srvoptions)
        WHERE option_name = 'managed')
  LOOP
    EXECUTE format('ALTER SERVER %I OPTIONS (ADD managed %L)', server_name, 'true');
  END LOOP;
END
$$;

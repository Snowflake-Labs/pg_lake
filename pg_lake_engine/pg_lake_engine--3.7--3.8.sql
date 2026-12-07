-- Upgrade script for pg_lake_engine from 3.7 to 3.8

-- Postgres-semantics wrappers for encode(bytea, 'base64') and
-- decode(text, 'base64'|'hex') pushdown; queries are rewritten to these and
-- evaluated by the duckdb_pglake implementations, so the local definitions
-- are dummies.
CREATE FUNCTION __lake__internal__nsp__.base64_encode_pg(bytea)
 RETURNS text
 LANGUAGE C
 IMMUTABLE PARALLEL SAFE STRICT
AS 'MODULE_PATHNAME', $function$pg_lake_internal_dummy_function$function$;

CREATE FUNCTION __lake__internal__nsp__.base64_decode_pg(text)
 RETURNS bytea
 LANGUAGE C
 IMMUTABLE PARALLEL SAFE STRICT
AS 'MODULE_PATHNAME', $function$pg_lake_internal_dummy_function$function$;

CREATE FUNCTION __lake__internal__nsp__.hex_decode_pg(text)
 RETURNS bytea
 LANGUAGE C
 IMMUTABLE PARALLEL SAFE STRICT
AS 'MODULE_PATHNAME', $function$pg_lake_internal_dummy_function$function$;

-- replaced by the wrappers above
DROP FUNCTION __lake__internal__nsp__.to_base64(bytea);
DROP FUNCTION __lake__internal__nsp__.from_base64(text);
DROP FUNCTION __lake__internal__nsp__.from_hex(text);

-- Where to delete from when a resolve_metadata row cannot be resolved into the
-- files it references. Only set for a table at its default managed location,
-- where nothing else may be stored under the prefix; NULL for every other row.
ALTER TABLE lake_engine.deletion_queue
    ADD COLUMN fallback_prefix text;

-- Recovery for a queued metadata.json that cleanup cannot resolve and has no
-- remembered fallback_prefix. Superuser only: both reach object storage with the
-- server's credentials over an operator-supplied path.
CREATE FUNCTION lake_engine.resolve_deletion_queue_path(queued_path text, delete_prefix text)
 RETURNS void
 LANGUAGE C
 STRICT
AS 'MODULE_PATHNAME', $function$resolve_deletion_queue_path$function$;
REVOKE ALL ON FUNCTION lake_engine.resolve_deletion_queue_path(text, text) FROM public;

CREATE FUNCTION lake_engine.forget_deletion_queue_path(queued_path text)
 RETURNS void
 LANGUAGE C
 STRICT
AS 'MODULE_PATHNAME', $function$forget_deletion_queue_path$function$;
REVOKE ALL ON FUNCTION lake_engine.forget_deletion_queue_path(text) FROM public;

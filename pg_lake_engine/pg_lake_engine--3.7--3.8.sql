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

-- DuckDB's error(), which raises its message when DuckDB evaluates it; a
-- pushed-down query calls it in place of a text cast that failed when it
-- was computed
CREATE FUNCTION __lake__internal__nsp__.error(text)
 RETURNS text
 LANGUAGE C
 VOLATILE PARALLEL SAFE STRICT
AS 'MODULE_PATHNAME', $function$pg_lake_internal_dummy_function$function$;

-- DuckDB's like_escape() and ilike_escape(), which LIKE and ILIKE are
-- rewritten to for the escape character that DuckDB's operators do not have
CREATE FUNCTION __lake__internal__nsp__.like_escape(text, text, text)
 RETURNS bool
 LANGUAGE C
 IMMUTABLE PARALLEL SAFE STRICT
AS 'MODULE_PATHNAME', $function$pg_lake_internal_dummy_function$function$;

CREATE FUNCTION __lake__internal__nsp__.like_escape(bpchar, text, text)
 RETURNS bool
 LANGUAGE C
 IMMUTABLE PARALLEL SAFE STRICT
AS 'MODULE_PATHNAME', $function$pg_lake_internal_dummy_function$function$;

CREATE FUNCTION __lake__internal__nsp__.ilike_escape(text, text, text)
 RETURNS bool
 LANGUAGE C
 IMMUTABLE PARALLEL SAFE STRICT
AS 'MODULE_PATHNAME', $function$pg_lake_internal_dummy_function$function$;

CREATE FUNCTION __lake__internal__nsp__.ilike_escape(bpchar, text, text)
 RETURNS bool
 LANGUAGE C
 IMMUTABLE PARALLEL SAFE STRICT
AS 'MODULE_PATHNAME', $function$pg_lake_internal_dummy_function$function$;

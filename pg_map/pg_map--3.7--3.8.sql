-- Upgrade script for pg_map from 3.7 to 3.8

-- regtype drops type modifiers, so this form takes them separately, as in
-- pg_attribute.atttypmod, with -1 or NULL for none. No defaults, so that a
-- call with two or three arguments still resolves to the form above.
CREATE FUNCTION
    map_type.create(keytype regtype, valtype regtype, typname text,
                    keytypmod int, valtypmod int)
    RETURNS regtype
    AS 'MODULE_PATHNAME', 'map_create'
    LANGUAGE 'c';

REVOKE EXECUTE ON FUNCTION map_type.create(regtype, regtype, text, int, int)
FROM public;

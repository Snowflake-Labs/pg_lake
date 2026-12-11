/*
 * Copyright 2025 Snowflake Inc.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "postgres.h"
#include "access/htup_details.h"
#include "catalog/pg_type_d.h"
#include "miscadmin.h"
#include "libpq-fe.h"

#include "catalog/namespace.h"
#include "pg_lake/extensions/pg_map.h"
#include "catalog/pg_namespace.h"
#include "pg_lake/pgduck/map.h"
#include "pg_lake/pgduck/type.h"
#include "parser/parse_func.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "utils/typcache.h"


char	   *ParseDuckDBFieldType(char **sourceString, bool *isArray);

static Oid	GetMapCreateFunctionOid(int nargs);
static Oid	PgMapSchemaOwner(void);

/*
 * GetOrCreatePGMapType takes a DuckDB map type name and decomposes it,
 * until we have all known types, and then creates the underlying pieces as
 * necessary.
 */
Oid
GetOrCreatePGMapType(const char *inputName)
{
	char	   *name = (char *) inputName;

	if (!IsMapType(name))
		ereport(ERROR, (errmsg("must be called with a valid MAP type name"),
						errcode(ERRCODE_INVALID_PARAMETER_VALUE)));


	/*
	 * we need to parse our the types; strings are of the form MAP(keytype,
	 * valtype).
	 */

	/* above assert checks that we are pointing at a MAP string */
	name += 3;

	while (isspace(*name))
		name++;

	if (*name != '(')
	{
		ereport(ERROR, (errmsg("missing expected '(' in MAP type definition"),
						errcode(ERRCODE_SYNTAX_ERROR)));
		return InvalidOid;
	}

	/* skip char as well as whitespace */
	name++;
	while (isspace(*name))
		name++;

	bool		isArray = false;
	char	   *keyType = ParseDuckDBFieldType(&name, &isArray);

	if (!keyType)
	{
		ereport(ERROR, (errmsg("couldn't parse key field type in MAP type definition"),
						errcode(ERRCODE_SYNTAX_ERROR)));
		return InvalidOid;
	}

	if (isArray)
	{
		ereport(ERROR, (errmsg("unsupported array type as key type in MAP definition"),
						errcode(ERRCODE_SYNTAX_ERROR)));
		return InvalidOid;
	}

	/* skip whitespace */
	while (isspace(*name))
		name++;

	/* skip comma */
	if (*name != ',')
	{
		ereport(ERROR, (errmsg("missing expected ',' in MAP type definition"),
						errcode(ERRCODE_SYNTAX_ERROR)));
		return InvalidOid;
	}
	name++;

	/* skip whitespace */
	while (isspace(*name))
		name++;

	/* parse the value type */
	char	   *valType = ParseDuckDBFieldType(&name, &isArray);

	if (!valType)
	{
		ereport(ERROR, (errmsg("couldn't parse value field type in MAP type definition"),
						errcode(ERRCODE_SYNTAX_ERROR)));
		return InvalidOid;
	}

	/* skip whitespace */
	while (isspace(*name))
		name++;

	/* skip closing paren */
	if (*name != ')')
	{
		ereport(ERROR, (errmsg("missing expected closing ')' in MAP type definition"),
						errcode(ERRCODE_SYNTAX_ERROR)));
		return InvalidOid;
	}

	ereport(DEBUG1, (errmsg("deconstructing MAP type with key type: '%s' and value type: '%s'", keyType, valType)));

	/*
	 * At this point we have the key and value types as strings, so we need to
	 * turn them into type oids, which we can then use to create the
	 * underlying map types.
	 */

	int			keyTypeMod = -1;
	int			valTypeMod = -1;
	Oid			keyOid = GetOrCreatePGTypeForDuckDBTypeName(keyType, &keyTypeMod);
	Oid			valOid = GetOrCreatePGTypeForDuckDBTypeName(valType, &valTypeMod);

	if (!OidIsValid(keyOid) || !OidIsValid(valOid))
	{
		ereport(ERROR, (errmsg("could not resolve key or value MAP type as postgres type"),
						errcode(ERRCODE_INTERNAL_ERROR)));
		return InvalidOid;
	}

	/*
	 * If we originally had a value array, convert the value type oid to the
	 * corresponding array type.  We do this only after we've validated
	 * everything else and have the Postgres Oid in hand.
	 */

	if (isArray)
		valOid = get_array_type(valOid);

	/*
	 * Now that we have Oids, we can run our map.create() function; we assume
	 * this is idempotent so aren't checking for existing map types; that's
	 * the job of the "pg_map" extension.
	 */

	/* switch to schema owner, we assume callers checked permissions */
	Oid			savedUserId = InvalidOid;
	int			savedSecurityContext = 0;

	GetUserIdAndSecContext(&savedUserId, &savedSecurityContext);
	SetUserIdAndSecContext(PgMapSchemaOwner(), SECURITY_LOCAL_USERID_CHANGE);

	/*
	 * pg_map before 3.8 has only the form without type modifiers, which makes
	 * numeric(10,2) values plain numeric.
	 */
	int			nargs = 5;
	Oid			mapCreateFunctionOid = GetMapCreateFunctionOid(nargs);

	if (!OidIsValid(mapCreateFunctionOid))
	{
		nargs = 3;
		mapCreateFunctionOid = GetMapCreateFunctionOid(nargs);
	}

	if (!OidIsValid(mapCreateFunctionOid))
		ereport(ERROR, (errmsg("could not find internal map creation function"),
						errhint("is the pg_map extension installed?"),
						errcode(ERRCODE_INTERNAL_ERROR)));

	/*
	 * We need to pass in NULL for the type name, so can't use
	 * OidFunctionCall5() directly; instead setup and call FunctionCallInvoke
	 * directly.
	 */

	FmgrInfo	flinfo;

	fmgr_info(mapCreateFunctionOid, &flinfo);
	LOCAL_FCINFO(fcinfo, 5);

	InitFunctionCallInfoData(*fcinfo, &flinfo, nargs, InvalidOid, NULL, NULL);

	fcinfo->args[0].value = ObjectIdGetDatum(keyOid);
	fcinfo->args[0].isnull = false;
	fcinfo->args[1].value = ObjectIdGetDatum(valOid);
	fcinfo->args[1].isnull = false;
	fcinfo->args[2].value = (Datum) 0;
	fcinfo->args[2].isnull = true;
	fcinfo->args[3].value = Int32GetDatum(keyTypeMod);
	fcinfo->args[3].isnull = false;
	fcinfo->args[4].value = Int32GetDatum(valTypeMod);
	fcinfo->args[4].isnull = false;

	Datum		createMapTypeResult = FunctionCallInvoke(fcinfo);

	SetUserIdAndSecContext(savedUserId, savedSecurityContext);

	return DatumGetObjectId(createMapTypeResult);
}


/*
 * GetMapCreateFunctionOid returns the form of map_type.create with nargs
 * arguments, 3 or 5, or InvalidOid if there is none.
 */
static Oid
GetMapCreateFunctionOid(int nargs)
{
	const Oid	argTypes[5] = {REGTYPEOID, REGTYPEOID, TEXTOID, INT4OID, INT4OID};

	Assert(nargs == 3 || nargs == 5);

	/* could probably cache this */
	return LookupFuncName(list_make2(makeString(MAP_TYPES_SCHEMA), makeString("create")),
						  nargs, argTypes, true);
}


/*
 * ResolveDomainBaseTypeAndTypmod returns the base type OID for a domain, or the
 * OID unchanged if it is not a domain, and also reports the type modifier that
 * belongs to the base type.  Map types are domains with special semantics and
 * are left as-is.
 *
 * A column whose type is a domain has atttypmod -1, because the modifier is
 * part of the domain and not of the column, so callers that need e.g. the
 * precision and scale of a numeric cannot get it from the attribute.  Without
 * this, a domain over numeric(10,2) looks like an unbounded numeric.
 *
 * *typeMod is only overwritten when the caller does not have a modifier of its
 * own, so an outer modifier keeps precedence over a nested one.  Note that
 * getBaseTypeAndTypmod expects to start from -1 and asserts as much when it
 * walks a stack of domains.
 */
Oid
ResolveDomainBaseTypeAndTypmod(Oid typeId, int32 *typeMod)
{
	if (!IsMapTypeOid(typeId) && get_typtype(typeId) == TYPTYPE_DOMAIN)
	{
		int32		baseTypeMod = -1;
		Oid			baseTypeId = getBaseTypeAndTypmod(typeId, &baseTypeMod);

		if (*typeMod == -1)
			*typeMod = baseTypeMod;

		return baseTypeId;
	}

	return typeId;
}


/*
 * GetDuckDBMapDefinitionForPGType returns a type definition string for a DuckDB map type.
 */
char *
GetDuckDBMapDefinitionForPGType(Oid postgresTypeId, CopyDataFormat format)
{
	Assert(IsMapTypeOid(postgresTypeId));

	/* Dereference the domain to get the underlying array type */
	postgresTypeId = getBaseType(postgresTypeId);

	/* Find the underlying element type from the array type */
	postgresTypeId = get_element_type(postgresTypeId);
	Assert(postgresTypeId != InvalidOid);

	/* Now retrieve the underlying pair type */
	TypeCacheEntry *typEntry = lookup_type_cache(postgresTypeId, TYPECACHE_TUPDESC);

	/*
	 * If for some reason we aren't able to find the type in the typecache
	 * it's an error.
	 */

	if (!typEntry)
		return NULL;

	TupleDesc	tupDesc = typEntry->tupDesc;

	if (!tupDesc)
		return NULL;

	/*
	 * A map type is composed of an array of keys and an array of values, so a
	 * 2-column composite type.
	 */

	Assert(tupDesc->natts == 2);

	Form_pg_attribute keysAttribute = TupleDescAttr(tupDesc, 0);
	Form_pg_attribute valuesAttribute = TupleDescAttr(tupDesc, 1);

	Assert(strcmp(NameStr(keysAttribute->attname), "key") == 0);
	Assert(strcmp(NameStr(valuesAttribute->attname), "val") == 0);

	/* We need to use the element type of the attribute for our lookups */
	return psprintf("MAP(%s,%s)",
					GetFullDuckDBTypeNameForPGType(MakePGType(keysAttribute->atttypid, keysAttribute->atttypmod),
												   format),
					GetFullDuckDBTypeNameForPGType(MakePGType(valuesAttribute->atttypid, valuesAttribute->atttypmod),
												   format)
		);
}


/*
 * GetMapKeyType returns the key type of the given map type.
 */
PGType
GetMapKeyType(Oid mapOid)
{
	/*
	 * mapOid is a domain over an array of key-value tuples. We need to
	 * extract key-value tuple type info.
	 */

	Assert(type_is_array_domain(mapOid));

	Oid			mapPairOid = get_base_element_type(mapOid);

	TypeCacheEntry *tupleLookup = lookup_type_cache(mapPairOid, TYPECACHE_TUPDESC);
	TupleDesc	tupDesc = tupleLookup->tupDesc;

	if (tupDesc->natts != 2)
	{
		ereport(ERROR, (errmsg("input type must have exactly 2 attributes")));
	}

	Form_pg_attribute keyAttribute = TupleDescAttr(tupDesc, 0);

	return MakePGType(keyAttribute->atttypid, keyAttribute->atttypmod);
}


/*
 * GetMapValueType returns the value type of the given map type.
 */
PGType
GetMapValueType(Oid mapOid)
{
	/*
	 * mapOid is a domain over an array of key-value tuples. We need to
	 * extract key-value tuple type info.
	 */

	Assert(type_is_array_domain(mapOid));

	Oid			mapPairOid = get_base_element_type(mapOid);

	TypeCacheEntry *tupleLookup = lookup_type_cache(mapPairOid, TYPECACHE_TUPDESC);
	TupleDesc	tupDesc = tupleLookup->tupDesc;

	if (tupDesc->natts != 2)
	{
		ereport(ERROR, (errmsg("input type must have exactly 2 attributes")));
	}

	Form_pg_attribute valAttribute = TupleDescAttr(tupDesc, 1);

	return MakePGType(valAttribute->atttypid, valAttribute->atttypmod);
}


/*
 * MapTypeSchemaOwner returns the OID of the map_type schema
 * owner.
 */
static Oid
PgMapSchemaOwner(void)
{
	const char *schemaName = "map_type";
	HeapTuple	schemaTuple = SearchSysCache1(NAMESPACENAME, CStringGetDatum(schemaName));

	if (!HeapTupleIsValid(schemaTuple))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_SCHEMA),
				 errmsg("schema \"%s\" does not exist", schemaName)));

	Form_pg_namespace schemaForm = (Form_pg_namespace) GETSTRUCT(schemaTuple);
	Oid			ownerId = schemaForm->nspowner;

	ReleaseSysCache(schemaTuple);

	return ownerId;
}

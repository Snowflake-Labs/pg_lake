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
#include "catalog/pg_type_d.h"
#include "miscadmin.h"

#include "access/table.h"
#include "access/tableam.h"
#include "access/relation.h"
#include "catalog/dependency.h"
#include "catalog/namespace.h"
#include "catalog/pg_attribute.h"
#include "catalog/pg_class.h"
#include "catalog/pg_foreign_server.h"
#include "catalog/pg_foreign_table.h"
#include "commands/dbcommands.h"
#include "commands/defrem.h"
#include "commands/extension.h"
#include "commands/tablecmds.h"
#include "common/string.h"
#include "foreign/foreign.h"
#include "nodes/makefuncs.h"
#include "nodes/nodes.h"
#include "nodes/value.h"
#include "parser/parse_type.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/typcache.h"
#include "utils/inval.h"

#include "pg_lake/access_method/access_method.h"
#include "pg_lake/copy/copy_format.h"
#include "pg_lake/ddl/alter_table.h"
#include "pg_lake/ddl/ddl_changes.h"
#include "pg_lake/ddl/create_table.h"
#include "pg_lake/ddl/utility_hook.h"
#include "pg_lake/describe/describe.h"
#include "pg_lake/extensions/pg_lake_iceberg.h"
#include "pg_lake/extensions/pg_lake_table.h"
#include "pg_lake/extensions/pg_lake_spatial.h"
#include "pg_lake/extensions/postgis.h"
#include "pg_lake/fdw/pg_lake_table.h"
#include "pg_lake/partitioning/partition_by_parser.h"
#include "pg_lake/fdw/row_ids.h"
#include "pg_lake/fdw/schema_operations/field_id_mapping_catalog.h"
#include "pg_lake/fdw/schema_operations/register_field_ids.h"
#include "pg_lake/iceberg/api.h"
#include "pg_lake/iceberg/catalog.h"
#include "pg_lake/iceberg/compatibility_mode.h"
#include "pg_lake/util/numeric.h"
#include "pg_lake/util/rel_utils.h"
#include "pg_lake/util/url_encode.h"
#include "pg_lake/parsetree/options.h"
#include "pg_lake/permissions/roles.h"
#include "pg_lake/partitioning/partition_spec_catalog.h"
#include "pg_lake/pgduck/client.h"
#include "pg_lake/pgduck/map.h"
#include "pg_lake/pgduck/numeric.h"
#include "pg_lake/pgduck/query_engine.h"
#include "pg_lake/pgduck/read_data.h"
#include "pg_lake/pgduck/region.h"
#include "pg_lake/pgduck/remote_storage.h"
#include "pg_lake/pgduck/type.h"
#include "pg_lake/pgduck/write_data.h"
#include "pg_lake/planner/dbt.h"
#include "pg_lake/query/execute.h"
#include "pg_lake/object_store_catalog/object_store_catalog.h"
#include "pg_lake/transaction/external_rest_catalog_table.h"
#include "pg_lake/transaction/track_iceberg_metadata_changes.h"
#include "pg_lake/rest_catalog/rest_catalog.h"
#include "pg_lake/storage/storage_credentials.h"


/* reserved column hook */
PgLakeIsReservedColumnNameHookType PgLakeIsReservedColumnNameHook = NULL;


static bool IsCreateLakeTable(CreateForeignTableStmt *createStmt);
static bool IsExternalEngineServerName(const char *serverName);
static bool ProcessCreateExternalEngineTable(ProcessUtilityParams * params);
static void AddLakeTableColumnDefinitions(CreateForeignTableStmt *createStmt);
static bool IsJsonOrCSVBackedTable(PgLakeTableType tableType, List *options);
static void ErrorIfUnsupportedColumnTypeForJsonOrCSVTables(List *columnDefList);
static void ErrorIfUsingGeometryWithoutSpatialAnalytics(List *columnDefList);
static void ErrorIfUnsupportedLakeTable(CreateForeignTableStmt *createStmt);
static void ErrorIfCreateForeignTableOnIcebergCatalog(CreateForeignTableStmt *createStmt);
static void RecordIcebergCatalogServerDependency(Oid relationId, List *options);
static char *ResolveWritableRestCatalogName(RestCatalogOptions * opts);
static void SetIcebergTableLocationOption(Oid relationId, char *location);
static bool LocationIsUnder(const char *location, const char *parent);
static void ErrorIfWritableTableWithReservedColumnName(List *columnDefList, PgLakeTableType tableType);
static void ErrorIfInvalidFilenameColumn(List *columnDefList);
static bool IsConflictingColumnNameForReadParquet(const char *columnName);
static CreateForeignTableStmt *GetCreateIcebergForeignTableStmtFromCreateStmt(CreateStmt *createStmt);
static void EnsureCreateIcebergTableColumnOptions(CreateStmt *createStmt);
static void EnsureCreateIcebergTableSupported(CreateStmt *createStmt);
static List *ExpandTableElements(List *tableElements);
static List *ExpandTableLikeClause(TableLikeClause *table_like_clause);

static bool ProcessCreateLakeTable(ProcessUtilityParams * params);
static bool ProcessCreateIcebergTableFromForeignTableStmt(ProcessUtilityParams * params);
static bool ProcessCreateIcebergTableFromCreateStmt(ProcessUtilityParams * params);
static void ErrorIfNotInManagedStorageRegion(char *location);
static void ErrorIfTypeUnsupportedForIcebergTablesInternal(Oid typeOid, int32 typmod, int level, char *columnName);
static void ErrorIfLocationIsNotEmpty(const char *location);
static void EnsureSupportedIcebergTableColumnDefinitions(List *columnDefList);
#if PG_VERSION_NUM >= 180000
static void ErrorIfTableContainsVirtualColumns(List *columnDefList);
#endif
static void ErrorIfTableContainsUnsupportedTypes(List *columnDefList);
static char *SetIcebergTableLocationOptionFromDefaultPrefix(Oid relationId,
															const char *defaultLocationPrefix,
															char *databaseName,
															char *schemaName, char *tableName);

/*
* CreatePgLakeTableCheckUnsupportedFeaturesPostProcess is a utility statement handler
* for checking unsupported features in CREATE FOREIGN TABLE statements that have to be called
* after the table has been created.
*
* We currently check for unsupported column types in CSV backed tables. It is much simpler
* to check for these features after the table has been created, such that Postgres has
* already done the heavy lifting of parsing the column definitions (e.g., bigserial is already
* converted to int8, etc.)
*/
void
CreatePgLakeTableCheckUnsupportedFeaturesPostProcess(ProcessUtilityParams * params, void *arg)
{
	PlannedStmt *plannedStmt = params->plannedStmt;

	if (!IsA(plannedStmt->utilityStmt, CreateForeignTableStmt))
	{
		/* not a foreign table */
		return;
	}

	CreateForeignTableStmt *createStmt =
		(CreateForeignTableStmt *) plannedStmt->utilityStmt;

	if (!IsCreateLakeTable(createStmt))
	{
		/* not a lake table */
		return;
	}

	PgLakeTableType tableType =
		GetPgLakeTableTypeViaServerName(createStmt->servername);
	List	   *options = createStmt->options;

	/* Parquet and JSON/CSV have different rules */
	if (IsJsonOrCSVBackedTable(tableType, options))
	{
		ErrorIfUnsupportedColumnTypeForJsonOrCSVTables(createStmt->base.tableElts);
	}

	/* cannot use geometry without pg_lake_spatial */
	ErrorIfUsingGeometryWithoutSpatialAnalytics(createStmt->base.tableElts);
}


/*
* IsJsonOrCSVBackedTable returns whether the given table is backed by a JSON
* or CSV file. It supports both the regular pg_lake tables
* and the writable pg_lake tables.
*/
static bool
IsJsonOrCSVBackedTable(PgLakeTableType tableType, List *options)
{
	DefElem    *pathOption = GetOption(options, "path");
	char	   *path = NULL;

	if (pathOption != NULL)
	{
		path = defGetString(pathOption);
	}

	CopyDataFormat format = DATA_FORMAT_INVALID;
	CopyDataCompression compression = DATA_COMPRESSION_INVALID;

	FindDataFormatAndCompression(tableType, path, options, &format, &compression);

	return (format == DATA_FORMAT_CSV || format == DATA_FORMAT_JSON);

}


/*
* ErrorIfUnsupportedColumnTypeForJsonOrCSVTables checks whether the given column
* definitions are supported for JSON/CSV backed pg_lake tables.
*/
static void
ErrorIfUnsupportedColumnTypeForJsonOrCSVTables(List *columnDefList)
{
	ListCell   *columnDefCell;

	List	   *restrictedColumnDefList =
		GetRestrictedColumnDefList(columnDefList);

	foreach(columnDefCell, restrictedColumnDefList)
	{

		ColumnDef  *columnDef = (ColumnDef *) lfirst(columnDefCell);
		int32		typmod = 0;
		Oid			typeOid = InvalidOid;

		typenameTypeIdAndMod(NULL, columnDef->typeName, &typeOid, &typmod);

		/*
		 * We prevent arrays, bytea, and structs because we perform pushdown
		 * operations on them. This breaks in CSV/JSON as we can't yet parse
		 * PostgreSQL array/composite/bytea syntax from DuckDB. Other types
		 * are either not pushed down or are treated as text.
		 */
		if (type_is_array(typeOid))
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("array types are not "
								   "supported for JSON/CSV backed pg_lake tables")));

		if (get_typtype(typeOid) == TYPTYPE_COMPOSITE)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("composite types are not "
								   "supported for JSON/CSV backed pg_lake tables")));

		if (typeOid == BYTEAOID)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("bytea type is not "
								   "supported for JSON/CSV backed pg_lake tables")));
	}
}


/*
* GetRestrictedColumnDefList returns a list of column definitions that are not
* pseudo-serial columns, LIKE or Constraint clauses.
*
* These are the column definitions that shows up in pre-utility hooks.
* However, due to a bug in other extension (e.g., Citus), we might see
* these pseudo-serial columns in the column definitions. See #863 for the
* details.
*
* So, we filter out these pseudo-serial columns, LIKE and Constraint clauses
* to get the actual column definitions.
*/
List *
GetRestrictedColumnDefList(List *columnDefList)
{
	List	   *restrictedColumnDefList = NIL;
	ListCell   *columnDefCell;

	foreach(columnDefCell, columnDefList)
	{
		if (!IsA(lfirst(columnDefCell), ColumnDef))
		{
			/* could be LIKE clause or constraint clause */
			continue;
		}

		ColumnDef  *columnDef = (ColumnDef *) lfirst(columnDefCell);

		/*
		 * might be null for partitions when specified constraint for parent
		 * column. e.g. CREATE TABLE child_table PARTITION OF parent_table (a
		 * unique) FOR VALUES FROM (0) TO (10);
		 */
		if (columnDef->typeName == NULL)
		{
			continue;
		}

		if (ColumnDefIsPseudoSerial(columnDef))
		{
			/*
			 * serial etc. is supported for iceberg tables, but
			 * typenameTypeIdAndMod() cannot resolve the type for these
			 * pseudo-types. We skip these.
			 */
			continue;
		}

		restrictedColumnDefList = lappend(restrictedColumnDefList, columnDef);
	}

	return restrictedColumnDefList;
}


/*
 * ErrorIfUsingGeometryWithoutSpatialAnalytics throws an error if there is
 * a geometry column, but pg_lake_spatial does not exist.
 *
 * We rely on pg_lake_spatial to push down certain PostGIS functions.
 * Users will get errors for queries that involve those function at some point,
 * perhaps in future releases, so we prefer to error out aggressively at
 * CREATE TABLE time.
 */
static void
ErrorIfUsingGeometryWithoutSpatialAnalytics(List *columnDefList)
{
	ListCell   *columnDefCell;

	List	   *restrictedColumnDefList =
		GetRestrictedColumnDefList(columnDefList);

	foreach(columnDefCell, restrictedColumnDefList)
	{
		ColumnDef  *columnDef = (ColumnDef *) lfirst(columnDefCell);
		int32		typmod = 0;
		Oid			typeOid = InvalidOid;

		typenameTypeIdAndMod(NULL, columnDef->typeName, &typeOid, &typmod);

		if (IsGeometryTypeId(typeOid))
			ErrorIfPgLakeSpatialNotEnabled();
	}
}



/*
* ErrorUnsupportedCreatePgLakeTableHandler is a utility statement handler for handling
* CREATE FOREIGN TABLE statements that are pg_lake tables.
*
* We check for unsupported features in the table definition, such as unsupported URLs or unsupported
* combinations such as writable tables without column definitions.
*
* Also blocks CREATE FOREIGN TABLE on iceberg_catalog servers, which have no
* handler. Tables should be created via CREATE TABLE ... USING iceberg instead.
*/
bool
ErrorUnsupportedCreatePgLakeTableHandler(ProcessUtilityParams * params, void *arg)
{
	PlannedStmt *plannedStmt = params->plannedStmt;

	if (!IsA(plannedStmt->utilityStmt, CreateForeignTableStmt))
	{
		/* not a foreign table */
		return false;
	}

	CreateForeignTableStmt *createStmt =
		(CreateForeignTableStmt *) plannedStmt->utilityStmt;

	ErrorIfCreateForeignTableOnIcebergCatalog(createStmt);

	if (!IsCreateLakeTable(createStmt))
	{
		/* not a lake table */
		return false;
	}

	ErrorIfUnsupportedLakeTable(createStmt);

	return false;
}


/*
 * ErrorIfCreateForeignTableOnIcebergCatalog blocks CREATE FOREIGN TABLE
 * when the target server uses the iceberg_catalog FDW, which has no handler.
 */
static void
ErrorIfCreateForeignTableOnIcebergCatalog(CreateForeignTableStmt *createStmt)
{
	ForeignServer *server =
		GetForeignServerByName(createStmt->servername, true);

	if (server == NULL)
		return;

	ForeignDataWrapper *fdw = GetForeignDataWrapper(server->fdwid);

	if (strcmp(fdw->fdwname, ICEBERG_CATALOG_FDW_NAME) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot create foreign tables on iceberg_catalog server \"%s\"",
						createStmt->servername),
				 errhint("Use CREATE TABLE ... USING iceberg WITH (catalog = '%s') instead.",
						 createStmt->servername)));
}


/*
 * ResolveWritableRestCatalogName picks the catalog prefix a new writable REST
 * catalog table is created under: the server's catalog_name if set, else the
 * prefix the catalog advertises on /v1/config, else the database name.
 *
 * The built-in pg_lake_rest_catalog skips discovery and always uses the
 * database name, so its tables keep the layout they have always had.  A
 * catalog that rejects /v1/config (Polaris or Lakekeeper without a warehouse)
 * yields no prefix, which also falls back to the database name.
 */
static char *
ResolveWritableRestCatalogName(RestCatalogOptions * opts)
{
	if (opts->catalogName != NULL)
		return pstrdup(opts->catalogName);

	if (!opts->isBuiltin)
	{
		char	   *advertisedPrefix = FetchRestCatalogConfigPrefix(opts);

		if (advertisedPrefix != NULL)
			return advertisedPrefix;
	}

	return get_database_name(MyDatabaseId);
}


/*
 * RecordIcebergCatalogServerDependency records a DEPENDENCY_NORMAL from
 * the iceberg table to its catalog server in pg_depend, so that
 * DROP SERVER is blocked while dependent tables exist (and
 * DROP SERVER CASCADE drops them).
 *
 * Both user-created iceberg_catalog servers and the three pre-created
 * built-in catalog servers get a dependency entry: the short reserved
 * names ('rest', 'snowflake', 'postgres', 'object_store') are mapped to the
 * corresponding built-in server (e.g. 'pg_lake_rest_catalog') via
 * ResolveCatalogServerName.
 */
static void
RecordIcebergCatalogServerDependency(Oid relationId, List *options)
{
	char	   *catalog = GetStringOption(options, "catalog", false);

	if (catalog == NULL)
		return;

	const char *serverName = ResolveCatalogServerName(catalog);
	ForeignServer *server = GetForeignServerByName(serverName, true);

	if (server == NULL)
		return;

	ObjectAddress myself;
	ObjectAddress referenced;

	myself.classId = RelationRelationId;
	myself.objectId = relationId;
	myself.objectSubId = 0;

	referenced.classId = ForeignServerRelationId;
	referenced.objectId = server->serverid;
	referenced.objectSubId = 0;

	recordDependencyOn(&myself, &referenced, DEPENDENCY_NORMAL);
}


/*
* ErrorIfUnsupportedLakeTable is a helper function for checking unsupported features
* in CREATE FOREIGN TABLE statements that are pg_lake tables.
*/
static void
ErrorIfUnsupportedLakeTable(CreateForeignTableStmt *createStmt)
{
	List	   *options = createStmt->options;
	DefElem    *pathOption = GetOption(options, "path");
	char	   *path = pathOption != NULL ? ResolveStageURL(defGetString(pathOption)) : "";
	DefElem    *locationOption = GetOption(options, "location");
	char	   *location = locationOption != NULL ? defGetString(locationOption) : "";

	bool		isWritable = GetBoolOption(createStmt->options, "writable", false);

	if (isWritable && createStmt->base.tableElts == NIL &&
		createStmt->base.partbound == NULL)
		ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR),
						errmsg("column list cannot be empty for writable "
							   "pg_lake tables")));

	if (!isWritable && pathOption == NULL)
		ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR),
						errmsg("\"path\" option is required for regular "
							   "pg_lake tables")));

	if (!isWritable && !IsSupportedURL(S3URLFromHadoopScheme(path)))
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("pg_lake_table: unsupported URL: \"%s\"", path)));
	}
	else if (!isWritable && S3URLFromHadoopScheme(path) != path)
	{
		/* only an Iceberg table reads s3a:// and s3n:// as s3:// */
		CopyDataFormat format = DATA_FORMAT_INVALID;
		CopyDataCompression compression = DATA_COMPRESSION_INVALID;

		FindDataFormatAndCompression(GetPgLakeTableTypeViaServerName(createStmt->servername),
									 path, options, &format, &compression);

		if (format != DATA_FORMAT_ICEBERG)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("pg_lake_table: unsupported URL: \"%s\"", path),
							errhint("s3a:// and s3n:// URLs are read as s3:// only in Iceberg tables; "
									"use the s3:// URL.")));
	}
	else if (isWritable && !IsSupportedURL(location))
	{

		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("pg_lake_table: unsupported URL: \"%s\"", location)));
	}

	if (isWritable)
		ErrorIfWritableTableWithReservedColumnName(createStmt->base.tableElts, PG_LAKE_TABLE_TYPE);

#if PG_VERSION_NUM >= 180000
	ErrorIfTableContainsVirtualColumns(createStmt->base.tableElts);
#endif
}

/*
 * ErrorIfWritableTableWithReservedColumnName errors if column list contains a column
 * with a reserved column name, which is also returned by duckdb's "read_parquet"
 * function.
 */
static void
ErrorIfWritableTableWithReservedColumnName(List *columnDefList, PgLakeTableType tableType)
{
	ListCell   *columnDefCell = NULL;

	foreach(columnDefCell, columnDefList)
	{
		/* could be LIKE clause or constraint clause */
		if (!IsA(lfirst(columnDefCell), ColumnDef))
		{
			continue;
		}

		ColumnDef  *columnDef = (ColumnDef *) lfirst(columnDefCell);

		if (IsConflictingColumnNameForReadParquet(columnDef->colname))
		{
			const char *tableTypeStr = PgLakeTableTypeToName(tableType);

			ereport(ERROR, (errcode(ERRCODE_RESERVED_NAME),
							errmsg("pg_lake_table: column name \"%s\" is reserved for "
								   "%s tables", columnDef->colname, tableTypeStr),
							errhint("Please use a different column name.")));
		}
	}
}

/*
 * ErrorIfInvalidFilenameColumn errors if the _filename column is not in the last place.
 */
static void
ErrorIfInvalidFilenameColumn(List *columnDefList)
{
	ListCell   *columnDefCell = NULL;
	bool		hasFilenameColumn = false;

	foreach(columnDefCell, columnDefList)
	{
		/* could be LIKE clause or constraint clause */
		if (!IsA(lfirst(columnDefCell), ColumnDef))
			continue;

		ColumnDef  *columnDef = (ColumnDef *) lfirst(columnDefCell);

		if (strcmp(columnDef->colname, "_filename") != 0)
			continue;

		int32		typmod = 0;
		Oid			typeOid = InvalidOid;
		bool		missingOK = true;

		Type		typeTuple = LookupTypeName(NULL, columnDef->typeName, &typmod, missingOK);

		if (typeTuple != NULL)
		{
			typeOid = typeTypeId(typeTuple);

			ReleaseSysCache(typeTuple);
		}

		if (typeOid != TEXTOID)
		{
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("_filename column must have type text")));
		}

		hasFilenameColumn = true;
	}

	if (!hasFilenameColumn)
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("no _filename column found"),
						errdetail("When using the filename option, the last column "
								  "must be _filename text")));
	}
}


/*
 * IsConflictingColumnNameForReadParquet returns true if given column name
 * is a column name which is also returned by duckdb's "read_parquet" calls.
 *
 * We rely on Duckdb's file_row_number and filename columns during
 * read_parquet calls.
 */
bool
IsConflictingColumnNameForReadParquet(const char *columnName)
{
	const char *reservedColumnNames[] = {"file_row_number", INTERNAL_FILENAME_COLUMN_NAME};
	const int	numReservedColumnNames = sizeof(reservedColumnNames) / sizeof(reservedColumnNames[0]);

	for (int reservedNameIndex = 0; reservedNameIndex < numReservedColumnNames; reservedNameIndex++)
	{
		if (pg_strcasecmp(columnName, reservedColumnNames[reservedNameIndex]) == 0)
		{
			return true;
		}
	}

	/* if we have a hook to check additional columns, call it now */
	if (PgLakeIsReservedColumnNameHook)
		return PgLakeIsReservedColumnNameHook(columnName);

	return false;
}

/*
 * ProcessPgLakeTable is a utility statement handler for handling
 * statements for creating pg_lake tables.
 *
 * Currently this code implements:
 * 1. Adding columns definitions to lake tables and external engine tables:
 *   - CREATE FOREIGN TABLE name () SERVER pg_lake OPTIONS (path 's3://...')
 *   - CREATE FOREIGN TABLE name () SERVER <pg_lake_remote server> OPTIONS (...)
 *
 * 2. CREATE TABLE USING syntax for iceberg tables:
 *   - CREATE TABLE name (<col_defs>) USING pg_lake_iceberg WITH (location = <>)
 */
bool
ProcessCreatePgLakeTable(ProcessUtilityParams * params, void *arg)
{
	PlannedStmt *plannedStmt = params->plannedStmt;

	if (IsA(plannedStmt->utilityStmt, CreateForeignTableStmt))
	{
		CreateForeignTableStmt *createStmt =
			(CreateForeignTableStmt *) plannedStmt->utilityStmt;

		if (IsPgLakeIcebergServerName(createStmt->servername))
		{
			return ProcessCreateIcebergTableFromForeignTableStmt(params);
		}
		else if (IsPgLakeServerName(createStmt->servername))
		{
			return ProcessCreateLakeTable(params);
		}
		else if (IsExternalEngineServerName(createStmt->servername))
		{
			return ProcessCreateExternalEngineTable(params);
		}
	}
	else if (IsA(plannedStmt->utilityStmt, CreateStmt))
	{
		return ProcessCreateIcebergTableFromCreateStmt(params);
	}

	return false;
}


/*
 * ProcessCreateLakeTable handles CREATE FOREIGN TABLE statements
 * that creates pg_lake tables.
 */
static bool
ProcessCreateLakeTable(ProcessUtilityParams * params)
{
	Assert(IsA(params->plannedStmt->utilityStmt, CreateForeignTableStmt));

	CreateForeignTableStmt *createStmt =
		(CreateForeignTableStmt *) params->plannedStmt->utilityStmt;

	if (!IsPgLakeServerName(createStmt->servername))
	{
		/* not a lake table */
		return false;
	}

	/* when creating a partition we always inherit columns from parent */
	if (createStmt->base.partbound != NULL)
		return false;

	/* get a writable copy of the parse tree */
	if (params->readOnlyTree)
		createStmt = (CreateForeignTableStmt *) CopyUtilityStmt(params);

	/*
	 * Resolve @STAGE/ prefix in the path option so the full URL is stored in
	 * the foreign table metadata rather than the @STAGE/ shorthand.
	 */
	DefElem    *pathOption = GetOption(createStmt->options, "path");

	if (pathOption != NULL)
	{
		char	   *path = defGetString(pathOption);
		char	   *resolvedPath = ResolveStageURL(path);

		if (resolvedPath != path)
			pathOption->arg = (Node *) makeString(resolvedPath);
	}

	/*
	 * If the column list is empty, we automatically fill it in.
	 */
	if (createStmt->base.tableElts == NIL)
	{
		/*
		 * Inferring the columns reads the file, which happens before
		 * CreateForeignTable checks USAGE on the server and before the FDW
		 * validator checks read access to the URL. Do both checks first.
		 */
		ForeignServer *server = GetForeignServerByName(createStmt->servername, false);
		AclResult	aclresult = object_aclcheck(ForeignServerRelationId,
												server->serverid,
												GetUserId(),
												ACL_USAGE);

		if (aclresult != ACLCHECK_OK)
			aclcheck_error(aclresult, OBJECT_FOREIGN_SERVER, server->servername);

		CheckURLReadAccess(pathOption != NULL ?
						   S3URLFromHadoopScheme(defGetString(pathOption)) : NULL);

		AddLakeTableColumnDefinitions(createStmt);

		/*
		 * Rerun all DDL handlers. We will not re-enter this path since the
		 * tableElts is no longer NIL.
		 */
		PgLakeCommonProcessUtility(params);
		return true;
	}

	/*
	 * If there is a filename option, check whether the _filename column is in
	 * the right place.
	 */
	bool		hasFilename = GetBoolOption(createStmt->options, "filename", false);

	if (hasFilename)
	{
		bool		isWritable = GetBoolOption(createStmt->options, "writable", false);

		if (isWritable)
			/* filename option is never allowed for writable tables */
			ereport(ERROR,
					(errcode(ERRCODE_SYNTAX_ERROR),
					 errmsg("\"filename\" option is not allowed for writable pg_lake tables")));

		ErrorIfInvalidFilenameColumn(createStmt->base.tableElts);
	}

	return false;
}


/*
 * ProcessCreateIcebergTableFromForeignTableStmt handles CREATE FOREIGN TABLE
 * statements that are pg_lake_iceberg tables.
 */
static bool
ProcessCreateIcebergTableFromForeignTableStmt(ProcessUtilityParams * params)
{
	Assert(IsA(params->plannedStmt->utilityStmt, CreateForeignTableStmt));

	CreateForeignTableStmt *createStmt =
		(CreateForeignTableStmt *) params->plannedStmt->utilityStmt;

	if (!IsPgLakeIcebergServerName(createStmt->servername))
	{
		/* not an iceberg table */
		return false;
	}

	/* we might adjust the parse tree */
	if (params->readOnlyTree)
		createStmt = (CreateForeignTableStmt *) CopyUtilityStmt(params);

	DefElem    *catalogOption = GetOption(createStmt->options, "catalog");

	if (catalogOption == NULL)
	{
		DefElem    *defaultCatalog = makeDefElem("catalog", (Node *) makeString(IcebergDefaultCatalog), -1);

		createStmt->options = lappend(createStmt->options, defaultCatalog);
	}
	else
	{
		/*
		 * The pre-created built-in catalog servers (pg_lake_rest_catalog,
		 * pg_lake_postgres_catalog, pg_lake_object_store_catalog) are
		 * internal anchors and must not be addressable via the user-facing
		 * catalog= option.  Users say catalog='rest' / 'snowflake' /
		 * 'postgres' / 'object_store' and we map short -> long internally.
		 */
		char	   *catalogVal = strVal(catalogOption->arg);

		if (IsBuiltinCatalogServerName(catalogVal))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("catalog name \"%s\" is reserved for an internal "
							"pg_lake_iceberg catalog server",
							catalogVal),
					 errhint("Use catalog='%s', '%s', '%s', or '%s' instead.",
							 REST_CATALOG_NAME,
							 SNOWFLAKE_CATALOG_NAME,
							 POSTGRES_CATALOG_NAME,
							 OBJECT_STORE_CATALOG_NAME)));
	}

	/*
	 * Seed compatibility_mode from pg_lake_iceberg.default_compatibility_mode
	 * when the table does not specify it explicitly. We persist only a
	 * non-default ('snowflake') value: 'auto' is the natural default, so an
	 * absent option already means auto. Persisting the resolved value makes
	 * the table self-describing -- its storage layout is fixed at creation
	 * and is unaffected by later changes to the GUC (the option itself is
	 * immutable).
	 */
	if (GetOption(createStmt->options, ICEBERG_COMPATIBILITY_MODE_OPTION) == NULL &&
		IcebergDefaultCompatibilityMode != ICEBERG_COMPAT_AUTO)
	{
		const char *modeName =
			IcebergCompatibilityModeName(IcebergDefaultCompatibilityMode);

		createStmt->options =
			lappend(createStmt->options,
					makeDefElem(ICEBERG_COMPATIBILITY_MODE_OPTION,
								(Node *) makeString(pstrdup(modeName)), -1));
	}

	bool		hasRestCatalogOption = HasRestCatalogTableOption(createStmt->options);
	bool		hasObjectStoreCatalogOption = HasObjectStoreCatalogTableOption(createStmt->options);

	/*
	 * For user-created iceberg_catalog servers, verify that the current user
	 * has USAGE privilege on the server.  Built-in catalog names ('rest',
	 * 'postgres', 'object_store') have no backing server object and skip this
	 * check — access is controlled by the lake_write role instead.
	 */
	if (hasRestCatalogOption)
	{
		char	   *catalog = GetStringOption(createStmt->options, "catalog", false);

		if (!IsCatalogOwnedByExtension(catalog))
		{
			ForeignServer *server = GetForeignServerByName(catalog, false);
			AclResult	aclresult = object_aclcheck(ForeignServerRelationId,
													server->serverid,
													GetUserId(),
													ACL_USAGE);

			if (aclresult != ACLCHECK_OK)
				aclcheck_error(aclresult, OBJECT_FOREIGN_SERVER, catalog);
		}

		/*
		 * A server without managed 'true' holds only tables whose state lives
		 * in the catalog, since pg_lake may not be allowed to maintain the
		 * tables of that catalog.
		 */
		if (RestCatalogServerHasUnmanagedTables(catalog) &&
			!HasReadOnlyOption(createStmt->options))
		{
			DefElem    *managedOption =
				GetOption(createStmt->options, MANAGED_CATALOG_TABLE_OPTION);

			if (managedOption == NULL)
				createStmt->options =
					lappend(createStmt->options,
							makeDefElem(MANAGED_CATALOG_TABLE_OPTION,
										(Node *) makeString("false"), -1));
			else if (defGetBoolean(managedOption) &&
					 IsCatalogOwnedByExtension(catalog) &&
					 IsHorizonCatalogServer(PG_LAKE_REST_CATALOG_SERVER_NAME))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("catalog \"%s\" only has unmanaged tables", catalog),
						 errdetail("The built-in REST catalog uses horizon authentication, "
								   "and that catalog maintains its tables itself.")));
			else if (defGetBoolean(managedOption) &&
					 pg_strcasecmp(catalog, SNOWFLAKE_CATALOG_NAME) == 0)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("catalog \"%s\" only has unmanaged tables", catalog),
						 errhint("Use catalog '%s' for tables that pg_lake manages.",
								 REST_CATALOG_NAME)));
			else if (defGetBoolean(managedOption))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("catalog server \"%s\" only has unmanaged tables", catalog),
						 errhint("Set the server option managed to 'true' to let "
								 "pg_lake manage the tables of the server.")));
		}
	}

	if (hasObjectStoreCatalogOption || hasRestCatalogOption)
	{
		Oid			namespaceId = RangeVarGetAndCheckCreationNamespace(createStmt->base.relation, NoLock, NULL);

		/*
		 * Read-only external catalog tables are a special case of Iceberg
		 * tables. They are recognized as Iceberg tables, but are not
		 * registered in any internal catalogs (e.g., lake_iceberg.tables).
		 * Instead, the table is created only in PostgreSQL’s system
		 * catalogs. When the table is queried, its metadata is fetched on
		 * demand from the external catalog.
		 *
		 * A managed=false REST table attaches to its catalog table the same
		 * way. It differs only in that pg_lake may also write it.
		 */
		bool		attachesToCatalogTable =
			HasReadOnlyOption(createStmt->options) ||
			(hasRestCatalogOption && HasUnmanagedCatalogTableOption(createStmt->options));

		/*
		 * Snowflake stores unquoted identifiers in uppercase, so a table
		 * attached through catalog='snowflake' would otherwise need every
		 * column quoted. Fold the inferred column names of a read_only table
		 * by default; an explicit lowercase_column_names option, including
		 * false, wins. Unmanaged tables are written by column name, so they
		 * keep the names of the catalog.
		 */
		DefElem    *attachCatalogOption = GetOption(createStmt->options, "catalog");

		if (HasReadOnlyOption(createStmt->options) &&
			createStmt->base.tableElts == NIL &&
			attachCatalogOption != NULL &&
			pg_strcasecmp(strVal(attachCatalogOption->arg), SNOWFLAKE_CATALOG_NAME) == 0 &&
			!HasOption(createStmt->options, LOWERCASE_COLUMN_NAMES_OPTION))
			createStmt->options =
				lappend(createStmt->options,
						makeDefElem(LOWERCASE_COLUMN_NAMES_OPTION,
									(Node *) makeString("true"), -1));

		if (attachesToCatalogTable &&
			GetOption(createStmt->options, "partition_by") != NULL)
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("external catalog iceberg tables do not "
								   "allow the partition_by option"),
							errdetail("Partitioning of an external catalog table is derived "
									  "from the source table in the external catalog.")));

		char	   *metadataLocation = NULL;
		Jsonb	   *catalogTableMetadata = NULL;

		/* an external table with columns that the catalog does not have yet */
		bool		createInCatalog = false;
		char	   *catalogNamespace = NULL;
		char	   *catalogTableName = NULL;
		char	   *catalogName = NULL;

		char	   *catalogNamespaceProvided = GetStringOption(createStmt->options, "catalog_namespace", false);

		/*
		 * Always provide catalog_namespace and catalog_table_name options for
		 * REST catalog iceberg tables. If not provided by user, we set them
		 * to default values. The default values are the table's schema name
		 * and table name.
		 */
		if (catalogNamespaceProvided == NULL && attachesToCatalogTable)
		{
			catalogNamespace = get_namespace_name(namespaceId);

			/* add catalog_namespace table options */
			createStmt->options =
				lappend(createStmt->options,
						makeDefElem("catalog_namespace", (Node *) makeString(catalogNamespace), -1));
		}
		else
		{
			catalogNamespace = catalogNamespaceProvided;
		}

		char	   *catalogTableNameProvided = GetStringOption(createStmt->options, "catalog_table_name", false);

		if (catalogTableNameProvided == NULL && attachesToCatalogTable)
		{
			catalogTableName = pstrdup(createStmt->base.relation->relname);
			createStmt->options =
				lappend(createStmt->options,
						makeDefElem("catalog_table_name", (Node *) makeString(catalogTableName), -1));
		}
		else
		{
			catalogTableName = catalogTableNameProvided;
		}

		char	   *catalogNameProvided = GetStringOption(createStmt->options, "catalog_name", false);

		if (catalogNameProvided == NULL && attachesToCatalogTable)
		{
			if (hasRestCatalogOption)
			{
				char	   *catalogOptionValue =
					GetStringOption(createStmt->options, "catalog", false);
				RestCatalogOptions *opts =
					ResolveRestCatalogOptions(catalogOptionValue);

				catalogName = opts->catalogName ? pstrdup(opts->catalogName)
					: FetchRestCatalogConfigPrefix(opts);
				if (catalogName == NULL)
					catalogName = get_database_name(MyDatabaseId);
			}
			else
				catalogName = get_database_name(MyDatabaseId);

			createStmt->options =
				lappend(createStmt->options,
						makeDefElem("catalog_name", (Node *) makeString(catalogName), -1));
		}
		else
		{
			catalogName = catalogNameProvided;
		}

		if (hasRestCatalogOption && attachesToCatalogTable &&
			!HasReadOnlyOption(createStmt->options) &&
			createStmt->base.tableElts != NIL)
		{
			char	   *catalogOptionValue = GetStringOption(createStmt->options, "catalog", false);
			RestCatalogOptions *opts =
				ResolveRestCatalogOptions(catalogOptionValue);

			createInCatalog = !RestCatalogTableExists(opts, catalogName,
													  catalogNamespace,
													  catalogTableName);
		}

		if (hasRestCatalogOption && attachesToCatalogTable && !createInCatalog)
		{
			char	   *catalogOptionValue = GetStringOption(createStmt->options, "catalog", false);
			RestCatalogOptions *opts =
				ResolveRestCatalogOptions(catalogOptionValue);

			RestCatalogLoadTableResult loadResult =
				ResolveReadOnlyRestCatalogTable(opts, &catalogName,
												&catalogNamespace,
												&catalogTableName);

			/* store the names that matched, which may be uppercase */
			SetStringOptionValue(createStmt->options, "catalog_name", catalogName);
			SetStringOptionValue(createStmt->options, "catalog_namespace", catalogNamespace);
			SetStringOptionValue(createStmt->options, "catalog_table_name", catalogTableName);

			metadataLocation = loadResult.metadataLocation;
			catalogTableMetadata = loadResult.metadata;
		}
		else if (hasObjectStoreCatalogOption && attachesToCatalogTable)
		{
			ErrorIfExternalObjectStoreCatalogDoesNotExist(catalogName);

			metadataLocation =
				GetTableMetadataLocationFromExternalObjectStoreCatalog(catalogName,
																	   catalogNamespace,
																	   catalogTableName);
		}

		if (!attachesToCatalogTable)
		{
			/*
			 * Writable tables derive catalog_namespace and catalog_table_name
			 * from the schema and table name, and the catalog prefix from the
			 * server unless catalog_name was supplied explicitly (including
			 * by pg_dump). Namespace and table-name overrides remain
			 * read-only.
			 */
			if (catalogNamespaceProvided != NULL ||
				catalogTableNameProvided != NULL ||
				(catalogNameProvided != NULL && !hasRestCatalogOption))
			{
				ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
								errmsg("writable %s catalog iceberg tables do not "
									   "allow explicit catalog options", hasObjectStoreCatalogOption ? OBJECT_STORE_CATALOG_NAME : REST_CATALOG_NAME)));
			}

			if (hasRestCatalogOption)
			{
				char	   *catalogOptionValue = GetStringOption(createStmt->options, "catalog", false);
				RestCatalogOptions *opts =
					ResolveRestCatalogOptions(catalogOptionValue);
				char	   *writableCatalogName = catalogNameProvided != NULL ?
					catalogNameProvided : ResolveWritableRestCatalogName(opts);

				if (writableCatalogName[0] == '\0')
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("catalog_name must not be empty")));

				/*
				 * Store the prefix only when it is not the database name, so
				 * tables on the default prefix behave exactly as before
				 * (including following a database rename). Explicit prefixes,
				 * including those replayed from pg_dump, are preserved as
				 * given.
				 */
				if (catalogNameProvided == NULL &&
					strcmp(writableCatalogName, get_database_name(MyDatabaseId)) != 0)
					createStmt->options =
						lappend(createStmt->options,
								makeDefElem("catalog_name",
											(Node *) makeString(writableCatalogName), -1));
			}
		}
		else if (createStmt->base.tableElts == NIL && attachesToCatalogTable)
		{
			/*
			 * Infer the columns from the metadata the catalog inlined in its
			 * loadTable response when it sent one.  Reading metadata.json
			 * from storage instead would fail on a catalog that only vends
			 * credentials: the relation does not exist yet, and credentials
			 * are resolved per relation, so nothing can push a secret for it.
			 */
			IcebergTableMetadata *metadata =
				catalogTableMetadata != NULL ?
				ParseIcebergTableMetadata(catalogTableMetadata) :
				ReadIcebergTableMetadata(metadataLocation);

			if (HasLowercaseColumnNamesOption(createStmt->options))
				LowercaseIcebergTableMetadataNames(metadata);
			TruncateIcebergTableMetadataNames(metadata, true);

			List	   *dataFileColumns =
				DescribeColumnsFromIcebergMetadata(metadata, false);

			createStmt->base.tableElts = dataFileColumns;
			MaybeConvertUnsupportedNumericColumnsToDouble(createStmt->base.tableElts);
			EnsureSupportedIcebergTableColumnDefinitions(createStmt->base.tableElts);

			/*
			 * Rerun all DDL handlers. We will not re-enter this path since
			 * the tableElts is no longer NIL.
			 */
			PgLakeCommonProcessUtility(params);

			return true;
		}
		else
		{
			MaybeConvertUnsupportedNumericColumnsToDouble(createStmt->base.tableElts);
			EnsureSupportedIcebergTableColumnDefinitions(createStmt->base.tableElts);

			PgLakeCommonParentProcessUtility(params);

			Oid			readOnlyRelId = RangeVarGetRelid(createStmt->base.relation, NoLock, false);

			/* Keep in sync with the writable-table call below. */
			RecordIcebergCatalogServerDependency(readOnlyRelId, createStmt->options);

			if (hasRestCatalogOption && !HasReadOnlyOption(createStmt->options))
				ErrorIfPgLakeManagesCatalogTable(readOnlyRelId);

			if (createInCatalog)
				CreateExternalRestCatalogTableInCatalog(readOnlyRelId,
														createStmt->base.tableElts);

			return true;
		}
	}

	MaybeConvertUnsupportedNumericColumnsToDouble(createStmt->base.tableElts);
	EnsureSupportedIcebergTableColumnDefinitions(createStmt->base.tableElts);

	Oid			namespaceId =
		RangeVarGetAndCheckCreationNamespace(createStmt->base.relation, NoLock, NULL);

	createStmt->base.tableElts = ExpandTableElements(createStmt->base.tableElts);

	if (createStmt->base.relation->schemaname == NULL)
	{
		/*
		 * Fix the schema name to be robust to search_path changes, since we
		 * rely on the schema name in PostProcessCreateIcebergTable.
		 */
		createStmt->base.relation->schemaname = get_namespace_name(namespaceId);
	}

	DefElem    *locationOption = GetOption(createStmt->options, "location");
	char	   *defaultLocationPrefix = GetIcebergDefaultLocationPrefix();

	if (hasObjectStoreCatalogOption)
	{
		const char *objectStoreCatalogLocationPrefix = GetObjectStoreDefaultLocationPrefix();

		if (objectStoreCatalogLocationPrefix == NULL)
		{
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg(OBJECT_STORE_CATALOG_NAME " catalog iceberg tables require "
								   "pg_lake_iceberg.object_store_catalog_location_prefix "
								   "to be set")));
		}

		if (InternalObjectStorePrefix == NULL)
		{
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg(OBJECT_STORE_CATALOG_NAME " catalog iceberg tables require "
								   "pg_lake_iceberg.internal_object_store_catalog_prefix "
								   "to be set")));
		}

		/* here we only deal with writable tables */
		Assert(!HasReadOnlyOption(createStmt->options));

		/*
		 * Anchor the table under the object store catalog's own root rather
		 * than pg_lake_iceberg.default_location_prefix.  catalog.json is
		 * composed from this root and records absolute metadata locations, so
		 * any other anchor publishes a catalog that points outside its own
		 * storage, and a reader authorized for the catalog's root then fails
		 * on every data read.  The "tables" segment keeps the tables siblings
		 * of the "catalog" segment.
		 */
		defaultLocationPrefix = psprintf("%s/%s/%s",
										 objectStoreCatalogLocationPrefix,
										 InternalObjectStorePrefix,
										 "tables");
	}

	if (hasRestCatalogOption && locationOption == NULL &&
		!HasReadOnlyOption(createStmt->options))
	{
		char	   *catalogOptionValue =
			GetStringOption(createStmt->options, "catalog", false);
		RestCatalogOptions *opts =
			ResolveRestCatalogOptions(catalogOptionValue);

		if (opts->locationPrefix != NULL)
			defaultLocationPrefix = opts->locationPrefix;
	}

	/*
	 * We will set the location by using the default location prefix when user
	 * does not specify the location but already set default locatipn prefix.
	 * We append the "database_name/schema_name/table_name/relation_id" to the
	 * default location prefix. Since the relation_id is available only after
	 * table is created at post hook, we set the location as a placeholder for
	 * now. We will replace the placeholder with the actual location at post
	 * hook.
	 */
	if (locationOption == NULL && (defaultLocationPrefix != NULL || hasRestCatalogOption))
	{
		DefElem    *defaultPlaceholder = makeDefElem("location", (Node *) makeString(DEFAULT_ICEBERG_LOCATION_PLACEHOLDER), -1);

		createStmt->options = lappend(createStmt->options, defaultPlaceholder);
	}


	/*
	 * Our CREATE FOREIGN TABLE statement is fully ready for execution, so we
	 * go to the parent ProcessUtility.
	 */
	PgLakeCommonParentProcessUtility(params);

	/*
	 * Repeat the type checks for CREATE FOREIGN TABLE .. PARTITION OF .. now
	 * that the column list is populated.
	 */
	if (createStmt->base.partbound != NULL)
	{
		MaybeConvertUnsupportedNumericColumnsToDouble(createStmt->base.tableElts);
		ErrorIfTableContainsUnsupportedTypes(createStmt->base.tableElts);
	}

	/* the table is now created, get its OID */
	Oid			relationId = RangeVarGetRelid(createStmt->base.relation, NoLock, false);

	/* Keep in sync with the read-only-table call above. */
	RecordIcebergCatalogServerDependency(relationId, createStmt->options);

	char	   *location = NULL;

	if (!hasRestCatalogOption && locationOption != NULL)
	{
		/*
		 * We use GetWritableTableLocation rather than looking at the option
		 * directly because it cleans up the separator.
		 */
		char	   *queryArguments = "";

		location = GetWritableTableLocation(relationId, &queryArguments);
	}
	else if (!hasRestCatalogOption)
	{
		/*
		 * replace default placeholder uri with the actual default uri for the
		 * table
		 */
		Assert(defaultLocationPrefix != NULL);

		char	   *databaseName = get_database_name(MyDatabaseId);
		char	   *tableName = createStmt->base.relation->relname;
		char	   *schemaName = createStmt->base.relation->schemaname;

		location = SetIcebergTableLocationOptionFromDefaultPrefix(relationId,
																  defaultLocationPrefix,
																  databaseName,
																  schemaName, tableName);
	}

	if (!hasRestCatalogOption)
	{
		ErrorIfLocationIsNotEmpty(location);
		ErrorIfNotInManagedStorageRegion(location);
	}

	char	   *namespaceLocation = NULL;

	if (hasRestCatalogOption)
	{
		/* here we only deal with writable rest catalog iceberg tables */
		Assert(!HasReadOnlyOption(createStmt->options));

		/*
		 * Reject a conflicting transaction target before namespace or staging
		 * calls.
		 */
		BindRelationToXactRestCatalog(relationId);

		/*
		 * For writable rest catalog iceberg tables, we register the namespace
		 * in the rest catalog. We do that later in the command processing so
		 * that any previous errors (e.g., table creation failures) prevents
		 * us from registering the namespace.
		 *
		 * Note that registering a namespace is not a transactional operation
		 * from pg_lake's perspective. If the subsequent table creation fails,
		 * the namespace registration will remain. We accept that tradeoff for
		 * simplicity as re-registering an existing namespace is a no-op. For
		 * a writable rest catalog iceberg table, the namespace is always the
		 * table's schema name.  The catalog prefix was resolved above and,
		 * when it is not the database name, stored as catalog_name.
		 */
		char	   *catalogOptionValue = GetStringOption(createStmt->options, "catalog", false);
		RestCatalogOptions *opts =
			ResolveRestCatalogOptions(catalogOptionValue);
		char	   *writableCatalogName =
			GetStringOption(createStmt->options, "catalog_name", false);

		if (writableCatalogName == NULL)
			writableCatalogName = get_database_name(MyDatabaseId);

		namespaceLocation =
			RegisterNamespaceToRestCatalog(opts, writableCatalogName,
										   get_namespace_name(namespaceId));
	}

	bool		hasRowIds = GetBoolOption(createStmt->options, "row_ids", false);

	/* when a table has row_ids, we need to create a sequence */
	if (hasRowIds)
		CreateRelationRowIdSequence(relationId);

	List	   *columnDefList = createStmt->base.tableElts;

	/*
	 * This function should run after StandardProcessUtility, such that the
	 * columnDefList is already the restricted list.
	 */
	Assert(list_length(GetRestrictedColumnDefList(columnDefList)) == list_length(columnDefList));


	List	   *ddlOps = NIL;

	IcebergDDLOperation *createDDLOp = palloc0(sizeof(IcebergDDLOperation));

	createDDLOp->type = DDL_TABLE_CREATE;
	createDDLOp->columnDefs = columnDefList;
	createDDLOp->hasCustomLocation = (locationOption != NULL);

	ddlOps = lappend(ddlOps, createDDLOp);

	ErrorIfInvalidBloomFilterColumnOptions(relationId, createStmt->options);

	/* make sure partition_by option is well formed */
	List	   *parsedTransforms = ParseIcebergTablePartitionBy(relationId);

	/* make sure adding default spec if table is created with partitioning */
	if (!IsIcebergTableWithDefaultPartitionSpec(relationId))
	{
		IcebergDDLOperation *defaultPartitionDDLOp = palloc0(sizeof(IcebergDDLOperation));

		defaultPartitionDDLOp->type = DDL_TABLE_SET_PARTITION_BY;
		defaultPartitionDDLOp->parsedTransforms = NIL;

		ddlOps = lappend(ddlOps, defaultPartitionDDLOp);
	}

	IcebergDDLOperation *partitionDDLOp = palloc0(sizeof(IcebergDDLOperation));

	partitionDDLOp->type = DDL_TABLE_SET_PARTITION_BY;
	partitionDDLOp->parsedTransforms = parsedTransforms;

	ddlOps = lappend(ddlOps, partitionDDLOp);

	ApplyDDLChanges(relationId, ddlOps);

	if (hasRestCatalogOption)
	{
		/*
		 * Field IDs and partition definitions now exist, but CTAS has not
		 * written data yet. Stage with the real schema and a requested
		 * location: the user's location option as given, as on other tables,
		 * or else pg_lake's usual per-relation location, so a re-created
		 * table never lands on a dropped table's files (Polaris otherwise
		 * assigns a name-based path). The catalog may honor it, pick its own
		 * (Nessie) or reject it, and the location it returns is what the
		 * table uses from here on. Keep the UUID in the transaction's
		 * metadata tracker for finalization at commit.
		 */
		char	   *requestedLocation = NULL;

		if (locationOption != NULL)
		{
			/* GetWritableTableLocation cleans up the separator */
			char	   *queryArguments = "";

			requestedLocation = GetWritableTableLocation(relationId, &queryArguments);
		}
		else if (defaultLocationPrefix != NULL)
		{
			requestedLocation =
				psprintf("%s/%s/%s/%s/%u", defaultLocationPrefix,
						 URLEncodePath(get_database_name(MyDatabaseId)),
						 URLEncodePath(createStmt->base.relation->schemaname),
						 URLEncodePath(createStmt->base.relation->relname),
						 relationId);

			/*
			 * Catalogs may only accept a table under the namespace location:
			 * Polaris names it after the raw schema name while the path above
			 * encodes it, and a location_prefix can sit outside the catalog's
			 * storage. Then request the same unique tail under the namespace
			 * location instead. Lakekeeper reports its warehouse root here,
			 * so the tail keeps the database and schema.
			 */
			if (namespaceLocation != NULL &&
				!LocationIsUnder(requestedLocation, namespaceLocation))
				requestedLocation =
					psprintf("%s/%s/%s/%s/%u",
							 StripTrailingSlash(namespaceLocation, false),
							 URLEncodePath(get_database_name(MyDatabaseId)),
							 URLEncodePath(createStmt->base.relation->schemaname),
							 URLEncodePath(createStmt->base.relation->relname),
							 relationId);
		}

		RestCatalogStagedTable staged =
			StartStageRestCatalogIcebergTableCreate(relationId,
													GetDataFileSchemaForTable(relationId),
													requestedLocation);

		if (locationOption != NULL &&
			strcmp(StripTrailingSlash(staged.location, false),
				   StripTrailingSlash(requestedLocation, false)) != 0)
			ereport(NOTICE,
					(errmsg("REST catalog assigned location \"%s\" instead of the requested \"%s\"",
							staged.location, requestedLocation),
					 errdetail("The table uses the location assigned by the catalog.")));

		SetIcebergTableLocationOption(relationId, staged.location);
		RecordRestCatalogStagedTable(relationId, staged.uuid);
		RecordRestCatalogRequestInTx(relationId, REST_CATALOG_CREATE_TABLE, "");
		ErrorIfNotInManagedStorageRegion(staged.location);
		ErrorIfLocationIsNotEmpty(staged.location);
	}

	/* signal that we already executed parent process utility */
	return true;
}

static void
EnsureSupportedIcebergTableColumnDefinitions(List *columnDefList)
{
#if PG_VERSION_NUM >= 180000
	ErrorIfTableContainsVirtualColumns(columnDefList);
#endif
	ErrorIfTableContainsUnsupportedTypes(columnDefList);
	ErrorIfWritableTableWithReservedColumnName(columnDefList, PG_LAKE_ICEBERG_TABLE_TYPE);
}


/*
 * ErrorIfInvalidBloomFilterColumnOptions errors if a
 * write.parquet.bloom-filter-enabled.column.<column> option names a column
 * that does not exist or whose Parquet type cannot have a bloom filter.
 * Intervals are written as structs.
 */
void
ErrorIfInvalidBloomFilterColumnOptions(Oid relationId, List *options)
{
	ListCell   *optionCell = NULL;

	foreach(optionCell, options)
	{
		DefElem    *option = lfirst(optionCell);
		const char *columnName = GetBloomFilterOptionColumnName(option->defname);

		if (columnName == NULL || option->defaction == DEFELEM_DROP)
			continue;

		AttrNumber	attrNumber = get_attnum(relationId, columnName);

		if (attrNumber <= 0)
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_COLUMN),
					 errmsg("column \"%s\" in option \"%s\" does not exist",
							columnName, option->defname)));

		Oid			typeId;
		int32		typmod;
		Oid			collationId;

		get_atttypetypmodcoll(relationId, attrNumber, &typeId, &typmod, &collationId);

		Oid			baseTypeId = getBaseTypeAndTypmod(typeId, &typmod);
		bool		supported = baseTypeId != BOOLOID &&
			baseTypeId != INTERVALOID &&
			!type_is_array(baseTypeId) &&
			get_typtype(baseTypeId) != TYPTYPE_COMPOSITE;

		if (supported && baseTypeId == NUMERICOID)
		{
			int			precision = 0;
			int			scale = 0;

			GetDuckdbAdjustedPrecisionAndScaleFromNumericTypeMod(typmod, &precision, &scale);

			/* wider decimals are written as fixed-length byte arrays */
			supported = precision <= 18;
		}

		if (!supported)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("column \"%s\" of type %s does not support Parquet bloom filters",
							columnName, format_type_be(typeId)),
					 errhint("Bloom filters are supported for primitive types other than "
							 "boolean and interval, and for numeric with a precision of "
							 "at most 18.")));
	}
}


/*
 * ErrorIfLocationIsNotEmpty errors if the given location is not empty.
 */
static void
ErrorIfLocationIsNotEmpty(const char *location)
{
	Assert(location != NULL);

	List	   *metadataFiles = ListRemoteFileNames(psprintf("%s/**", location));

	if (metadataFiles != NIL)
	{
		ereport(ERROR, (errcode(ERRCODE_DUPLICATE_FILE),
						errmsg("location \"%s\" is not empty", location),
						errhint("Please use an empty location.")));
	}
}

/*
 * ProcessCreateIcebergTableFromCreateStmt handles "CREATE TABLE USING pg_lake_iceberg"
 * statements. Behind the scenes, we convert "CREATE TABLE USING pg_lake_iceberg" statement
 * to "CREATE FOREIGN TABLE SERVER pg_lake_iceberg" statement for ease of use.
 *
 * We need to ensure that the CREATE TABLE statement does not contain anything
 * (e.g. temporary table, unlogged table) that Postgres ignores during conversion
 * to foreign tables.
 */
static bool
ProcessCreateIcebergTableFromCreateStmt(ProcessUtilityParams * params)
{
	Assert(IsA(params->plannedStmt->utilityStmt, CreateStmt));

	CreateStmt *createStmt =
		(CreateStmt *) params->plannedStmt->utilityStmt;

	if (creating_extension)
	{
		/*
		 * We don't want to break any extensions that create its own metadata
		 * tables during create/alter extension update commands by using
		 * pg_lake_iceberg access method. This includes our own extensions
		 * such as pg_lake_iceberg as well as other extensions that use
		 * metadata tables, such as pg_cron.
		 *
		 * However, if the extension explicitly specifies USING iceberg, we
		 * allow the iceberg table creation.
		 */
		if (createStmt->accessMethod == NULL &&
			IsPgLakeIcebergAccessMethod(default_table_access_method))
		{
			createStmt->accessMethod = DEFAULT_TABLE_ACCESS_METHOD;
			return false;
		}
		else if (createStmt->accessMethod != NULL &&
				 !IsPgLakeIcebergAccessMethod(createStmt->accessMethod))
		{
			return false;
		}
	}

	PgLakeTableType tableType = GetPgLakeTableTypeViaAccessMethod(createStmt->accessMethod);

	if (tableType != PG_LAKE_ICEBERG_TABLE_TYPE)
	{
		/* not an iceberg table */
		return false;
	}

	/*
	 * We replace the CreateStmt, but still copy the underlying utility
	 * statement.
	 */
	if (params->readOnlyTree)
		createStmt = (CreateStmt *) CopyUtilityStmt(params);

	if (IsDBTTempTable(createStmt->relation))
	{
		/*
		 * replace the default access method to heap for temp tables when dbt
		 * runs to prevent errors during materiazed = incremental mode. We
		 * must replace the access method since it throws error at its
		 * am_handler as it is a placeholder access method.
		 */
		createStmt->accessMethod = DEFAULT_TABLE_ACCESS_METHOD;
		return false;
	}

	createStmt->tableElts = ExpandTableElements(createStmt->tableElts);
	EnsureCreateIcebergTableSupported(createStmt);

	CreateForeignTableStmt *createIcebergTableStmt =
		GetCreateIcebergForeignTableStmtFromCreateStmt(createStmt);

	/* replace the utility statement */
	params->plannedStmt->utilityStmt = (Node *) createIcebergTableStmt;

	/*
	 * Rerun all DDL handlers. We will not re-enter this path since the
	 * statement is no longer a CreateStmt.
	 */
	PgLakeCommonProcessUtility(params);
	return true;
}


/*
 * GetCreateIcebergForeignTableStmtFromCreateStmt returns a statement
 * "CREATE FOREIGN TABLE SERVER pg_lake_iceberg" from a statement
 * "CREATE TABLE USING pg_lake_iceberg".
 */
static CreateForeignTableStmt *
GetCreateIcebergForeignTableStmtFromCreateStmt(CreateStmt *createStmt)
{
	CreateForeignTableStmt *foreignTableStmt = makeNode(CreateForeignTableStmt);

	/* we use the same names for foreign server and access method names  */
	foreignTableStmt->servername = PG_LAKE_ICEBERG_SERVER_NAME;
	foreignTableStmt->options = createStmt->options;
	foreignTableStmt->base = *createStmt;
	foreignTableStmt->base.accessMethod = NULL;
	foreignTableStmt->base.type = T_CreateForeignTableStmt;

	/* remove WITH options from the original CREATE statement */
	foreignTableStmt->base.options = NIL;

	return foreignTableStmt;
}


/*
 * EnsureCreateIcebergTableColumnOptions ensures that the given CREATE TABLE statement
 * does not have any column storage or compression options that are not supported.
 *
 * We do not need to check for column constraints since Postgres will throw error
 * if it is not supported for foreign tables.
 */
static void
EnsureCreateIcebergTableColumnOptions(CreateStmt *createStmt)
{
	ListCell   *columnDefCell = NULL;

	foreach(columnDefCell, createStmt->tableElts)
	{
		/*
		 * This might be Constraint, e.g. (a int, check (a > 10)) or
		 * TableLikeClause, e.g. (LIKE other_table).
		 *
		 * When it is constraint, we don't need to check anything. Postgres
		 * will throw error if it is not supported for foreign tables.
		 *
		 * When it is TableLikeClause, we don't need to check anything.
		 * Postgres will throw error LIKE clause is not supported for foreign
		 * tables.
		 */
		if (!IsA(lfirst(columnDefCell), ColumnDef))
		{
			continue;
		}

		ColumnDef  *columnDef = (ColumnDef *) lfirst(columnDefCell);

		if (columnDef->storage_name != NULL)
		{
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("pg_lake_table: column storage is not allowed for "
								   "pg_lake_iceberg tables")));
		}

		if (columnDef->compression != NULL)
		{
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("pg_lake_table: column compression is not allowed for "
								   "pg_lake_iceberg tables")));
		}
	}

	return;
}

/*
 * EnsureCreateIcebergTableSupported checks whether the given
 * "CREATE TABLE USING pg_lake_iceberg" statement is valid to convert to
 * "CREATE FOREIGN TABLE SERVER pg_lake_iceberg" statement.
 *
 * We make sure "CREATE TABLE" syntax has no part which would not be valid for
 * foreign tables. We need to check most of these since Postgres does not
 * throw error during the conversion and the parts are silently ignored.
 *
 * We intentionally does not check "constraints" and "table options" since Postgres
 * validates and throws errors for these as they are also accepted by foreign tables.
 */
static void
EnsureCreateIcebergTableSupported(CreateStmt *createStmt)
{
	if (createStmt->relation->relpersistence == RELPERSISTENCE_TEMP)
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("pg_lake_table: temporary tables are not allowed "
							   "for pg_lake_iceberg tables")));
	}

	if (createStmt->relation->relpersistence == RELPERSISTENCE_UNLOGGED)
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("pg_lake_table: unlogged tables are not allowed "
							   "for pg_lake_iceberg tables")));
	}

	if (createStmt->partspec != NULL)
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("pg_lake_table: partitioned tables are not allowed "
							   "for pg_lake_iceberg tables")));
	}

	if (createStmt->tablespacename != NULL)
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("pg_lake_table: tablespace is not allowed "
							   "for pg_lake_iceberg tables")));
	}

	if (createStmt->ofTypename != NULL)
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("pg_lake_table: CREATE TABLE OF is not allowed "
							   "for pg_lake_iceberg tables")));
	}

	EnsureCreateIcebergTableColumnOptions(createStmt);

	return;
}


/*
 * ProcessCreateExternalEngineTable handles
 * - CREATE FOREIGN TABLE name () SERVER <pg_lake_remote server> OPTIONS (...)
 *
 * by filling in the column definitions based on the columns of the table on
 * the query engine.
 */
static bool
ProcessCreateExternalEngineTable(ProcessUtilityParams * params)
{
	CreateForeignTableStmt *createStmt =
		(CreateForeignTableStmt *) params->plannedStmt->utilityStmt;

	/* partitions and inheritors get their columns from their parents */
	if (createStmt->base.tableElts != NIL ||
		createStmt->base.partbound != NULL ||
		createStmt->base.inhRelations != NIL)
		return false;

	/* let PostgreSQL skip a table that exists in the schema to create it in */
	if (createStmt->base.if_not_exists)
	{
		RangeVar   *relation = createStmt->base.relation;
		Oid			namespaceId = RangeVarGetCreationNamespace(relation);

		if (OidIsValid(get_relname_relid(relation->relname, namespaceId)))
			return false;
	}

	ForeignServer *server = GetForeignServerByName(createStmt->servername, false);
	ForeignDataWrapper *foreignDataWrapper = GetForeignDataWrapper(server->fdwid);

	/*
	 * Before we connect to the engine, check what CREATE FOREIGN TABLE
	 * checks: USAGE on the server, and the options of the table, which only
	 * superusers can set, since they decide what the engine reads.
	 */
	AclResult	aclResult = object_aclcheck(ForeignServerRelationId, server->serverid,
											GetUserId(), ACL_USAGE);

	if (aclResult != ACLCHECK_OK)
		aclcheck_error(aclResult, OBJECT_FOREIGN_SERVER, server->servername);

	transformGenericOptions(ForeignTableRelationId, PointerGetDatum(NULL),
							createStmt->options, foreignDataWrapper->fdwvalidator);

	/* get a writable copy of the parse tree */
	if (params->readOnlyTree)
		createStmt = (CreateForeignTableStmt *) CopyUtilityStmt(params);

	createStmt->base.tableElts =
		DescribeColumnsForExternalEngineTable(server->serverid, createStmt->options);

	/*
	 * Rerun all DDL handlers. We will not re-enter this path since the
	 * tableElts is no longer NIL.
	 */
	PgLakeCommonProcessUtility(params);
	return true;
}


/*
 * IsExternalEngineServerName returns whether the given server is a server of
 * the pg_lake_remote foreign data wrapper.
 */
static bool
IsExternalEngineServerName(const char *serverName)
{
	bool		missingOK = true;
	ForeignServer *foreignServer = GetForeignServerByName(serverName, missingOK);

	if (foreignServer == NULL)
	{
		/* server does not exist, let postgres handle it */
		return false;
	}

	ForeignDataWrapper *foreignDataWrapper =
		GetForeignDataWrapper(foreignServer->fdwid);

	return strcmp(foreignDataWrapper->fdwname, PG_LAKE_REMOTE_FDW_NAME) == 0;
}


/*
 * IsCreateLakeTable returns whether the given CREATE FOREIGN TABLE statement
 * will create a lake table.
 */
static bool
IsCreateLakeTable(CreateForeignTableStmt *createStmt)
{
	bool		missingOK = true;
	ForeignServer *foreignServer =
		GetForeignServerByName(createStmt->servername, missingOK);

	if (foreignServer == NULL)
	{
		/* server does not exist, let postgres handle it */
		return false;
	}

	ForeignDataWrapper *foreignDataWrapper =
		GetForeignDataWrapper(foreignServer->fdwid);

	if (strncasecmp(foreignDataWrapper->fdwname, PG_LAKE_TABLE, strlen(PG_LAKE_TABLE)) != 0)
	{
		/* not our FDW */
		return false;
	}

	return true;
}


/*
 * AddLakeTableColumnDefinitions handles
 * - CREATE FOREIGN TABLE name () SERVER pg_lake OPTIONS (path 's3://...')
 *
 * by filling in the column definitions based on the columns of the file.
 */
static void
AddLakeTableColumnDefinitions(CreateForeignTableStmt *createStmt)
{
	if (createStmt->base.tableElts != NIL)
	{
		/* user already decided on columns */
		return;
	}

	List	   *options = createStmt->options;

	/* set the new column definition list */
	CopyDataFormat format = DATA_FORMAT_INVALID;
	CopyDataCompression compression = DATA_COMPRESSION_INVALID;
	PgLakeTableType tableType = GetPgLakeTableTypeViaServerName(createStmt->servername);

	DefElem    *pathOption = GetOption(options, "path");
	char	   *path = pathOption != NULL ? defGetString(pathOption) : "";

	Assert(IsSupportedURL(S3URLFromHadoopScheme(path)));

	/* determine format & compression to make DESCRIBE more precise */
	FindDataFormatAndCompression(tableType, path, options, &format, &compression);

	List	   *dataFileColumns = DescribeColumnsForURL(path,
														format, compression,
														createStmt->options, true);

	createStmt->base.tableElts = dataFileColumns;

	if (format == DATA_FORMAT_CSV)
	{
		createStmt->options = SniffCSVOptions(path, compression, createStmt->options);
	}
}


/*
 * Transform a list of base table elements into a list of ColumnDefs (to the
 * extent that we can).
 *
 * Right now we just expand out TableLikeClause into the corresponding
 * ColumnDef elements, but it is possible there would be additional types that
 * we don't handle in this case.  These will just get handed post-transform to
 * the underlying CreateStmt utility handler, so will presumably just error if
 * we don't know what to do.
 *
 * While Iceberg tables can conceivably support more complicated things like
 * constraints, we are only considering column definitions for now.
 */
static List *
ExpandTableElements(List *tableElements)
{
	List	   *expandedTableElements = NIL;
	ListCell   *listCell;

	foreach(listCell, tableElements)
	{
		Node	   *node = (Node *) lfirst(listCell);

		if (IsA(node, TableLikeClause))
		{
			/* expand our LIKE into any number of columns, including 0 */
			expandedTableElements = list_concat(expandedTableElements, ExpandTableLikeClause((TableLikeClause *) node));
		}
		else
		{
			/*
			 * Anything else (ColumnDef, check constraints, etc) just gets
			 * persisted as-is.
			 */
			expandedTableElements = lappend(expandedTableElements, node);
		}
	}
	return expandedTableElements;
}


/*
 * Expand the TableLikeClause into a list of underlying ColumnDefs. This is
 * intended to allow you to transform the data to replace the column defs to
 * support LIKE in our Iceberg tables.
 *
 * Heavily borrows from transformTableLikeClause().
 */
static List *
ExpandTableLikeClause(TableLikeClause *table_like_clause)
{
	AttrNumber	parent_attno;
	Relation	relation;
	TupleDesc	tupleDesc;
	List	   *newColumns = NIL;
	AclResult	aclresult;

	/* Sanity-check that we don't have any unsupported options here */
	if (table_like_clause->options != 0)
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("only basic \"LIKE table\" is supported; no \"INCLUDING\" clause support for iceberg tables")));
	}

	/* Open the relation referenced by the LIKE clause */
	relation = relation_openrv(table_like_clause->relation, AccessShareLock);

	if (relation->rd_rel->relkind != RELKIND_RELATION &&
		relation->rd_rel->relkind != RELKIND_VIEW &&
		relation->rd_rel->relkind != RELKIND_MATVIEW &&
		relation->rd_rel->relkind != RELKIND_COMPOSITE_TYPE &&
		relation->rd_rel->relkind != RELKIND_FOREIGN_TABLE &&
		relation->rd_rel->relkind != RELKIND_PARTITIONED_TABLE)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is invalid in LIKE clause",
						RelationGetRelationName(relation)),
				 errdetail_relkind_not_supported(relation->rd_rel->relkind)));

	/*
	 * Check for privileges
	 */
	if (relation->rd_rel->relkind == RELKIND_COMPOSITE_TYPE)
	{
		aclresult = object_aclcheck(TypeRelationId, relation->rd_rel->reltype, GetUserId(),
									ACL_USAGE);
		if (aclresult != ACLCHECK_OK)
			aclcheck_error(aclresult, OBJECT_TYPE,
						   RelationGetRelationName(relation));
	}
	else
	{
		aclresult = pg_class_aclcheck(RelationGetRelid(relation), GetUserId(),
									  ACL_SELECT);
		if (aclresult != ACLCHECK_OK)
			aclcheck_error(aclresult, get_relkind_objtype(relation->rd_rel->relkind),
						   RelationGetRelationName(relation));
	}

	tupleDesc = RelationGetDescr(relation);

	/*
	 * Insert the copied attributes into the cxt for the new table definition.
	 * We must do this now so that they appear in the table in the relative
	 * position where the LIKE clause is, as required by SQL99.
	 */
	for (parent_attno = 1; parent_attno <= tupleDesc->natts;
		 parent_attno++)
	{
		Form_pg_attribute attribute = TupleDescAttr(tupleDesc,
													parent_attno - 1);
		ColumnDef  *def;

		/*
		 * Ignore dropped columns in the parent.
		 */
		if (attribute->attisdropped)
			continue;

		/*
		 * Create a new column, which is marked as NOT inherited.
		 *
		 * For constraints, ONLY the not-null constraint is inherited by the
		 * new column definition per SQL99.
		 */
		def = makeColumnDef(NameStr(attribute->attname), attribute->atttypid,
							attribute->atttypmod, attribute->attcollation);
		def->is_not_null = attribute->attnotnull;

		/*
		 * Add to column list
		 */
		newColumns = lappend(newColumns, def);

		def->storage = 0;
		def->compression = NULL;
	}

	/*
	 * Close the parent rel, but keep our AccessShareLock on it until xact
	 * commit.  That will prevent someone else from deleting or ALTERing the
	 * parent before we can finish creating.
	 */
	table_close(relation, NoLock);

	return newColumns;
}


/*
 * SetIcebergTableLocationOptionFromDefaultPrefix sets the location option for
 * given iceberg table via internal api. Location will be in the format of
 * "<database>/<schema>/<table>/<relationId>"
 */
static char *
SetIcebergTableLocationOptionFromDefaultPrefix(Oid relationId,
											   const char *defaultLocationPrefix,
											   char *databaseName,
											   char *schemaName, char *tableName)
{
	Assert(IsPgLakeIcebergForeignTableById(relationId));

	StringInfo	location = makeStringInfo();

	appendStringInfo(location, "%s/%s/%s/%s/%u", defaultLocationPrefix,
					 URLEncodePath(databaseName), URLEncodePath(schemaName),
					 URLEncodePath(tableName), relationId);

	SetIcebergTableLocationOption(relationId, location->data);
	return location->data;
}

/*
 * LocationIsUnder reports whether location is parent itself or a path below
 * it, ignoring a trailing slash on parent.
 */
static bool
LocationIsUnder(const char *location, const char *parent)
{
	size_t		parentLength = strlen(parent);

	while (parentLength > 0 && parent[parentLength - 1] == '/')
		parentLength--;

	return strncmp(location, parent, parentLength) == 0 &&
		(location[parentLength] == '\0' || location[parentLength] == '/');
}


static void
SetIcebergTableLocationOption(Oid relationId, char *location)
{
	DefElem    *locationOption = makeDefElem("location", (Node *) makeString(location), -1);

	locationOption->defaction = DEFELEM_SET;

	AlterTableCmd *setLocationOptionCmd = makeNode(AlterTableCmd);

	setLocationOptionCmd->subtype = AT_GenericOptions;
	setLocationOptionCmd->def = (Node *) list_make1(locationOption);

	AlterTableStmt *alterTable = makeNode(AlterTableStmt);

	alterTable->relation = makeRangeVar(get_namespace_name(get_rel_namespace(relationId)),
										get_rel_name(relationId), -1);
	alterTable->objtype = OBJECT_FOREIGN_TABLE;
	alterTable->cmds = list_make1(setLocationOptionCmd);

	PlannedStmt *plannedStmt = makeNode(PlannedStmt);

	plannedStmt->commandType = CMD_UTILITY;
	plannedStmt->utilityStmt = (Node *) alterTable;

	/*
	 * This internal CREATE-time assignment bypasses our ALTER immutability
	 * guard, while still running the foreign-table option validator.
	 */
	standard_ProcessUtility(plannedStmt, "ALTER FOREIGN TABLE", false,
							PROCESS_UTILITY_QUERY, NULL, NULL, None_Receiver, NULL);

}

#if PG_VERSION_NUM >= 180000
/*
 * ErrorIfTableContainsVirtualColumns throws an error if the given column definitions
 */
static void
ErrorIfTableContainsVirtualColumns(List *columnDefList)
{
	List	   *restrictedColumnDefList =
		GetRestrictedColumnDefList(columnDefList);

	ListCell   *columnDefCell = NULL;

	foreach(columnDefCell, restrictedColumnDefList)
	{
		ColumnDef  *columnDef = (ColumnDef *) lfirst(columnDefCell);

		List	   *constraints = columnDef->constraints;

		ListCell   *constraintCell = NULL;

		foreach(constraintCell, constraints)
		{
			Constraint *constraint = lfirst(constraintCell);

			if (constraint->contype == CONSTR_GENERATED && constraint->generated_kind == ATTRIBUTE_GENERATED_VIRTUAL)
			{
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								errmsg("virtual generated columns are not supported"),
								errdetail("Iceberg tables do not support virtual generated columns.")));
			}
		}
	}
}
#endif


/*
 * ErrorIfTableContainsUnsupportedTypes throws an error if the given column
 * definitions contain unsupported types for Iceberg tables.
 */
static void
ErrorIfTableContainsUnsupportedTypes(List *columnDefList)
{
	ListCell   *columnDefCell;

	List	   *restrictedColumnDefList =
		GetRestrictedColumnDefList(columnDefList);

	foreach(columnDefCell, restrictedColumnDefList)
	{
		ColumnDef  *columnDef = (ColumnDef *) lfirst(columnDefCell);

		int32		typmod = 0;
		Oid			typeOid = InvalidOid;

		typenameTypeIdAndMod(NULL, columnDef->typeName, &typeOid, &typmod);

		ErrorIfTypeUnsupportedForIcebergTables(typeOid, typmod,
											   columnDef->colname);
	}
}




/*
* ColumnDefIsPseudoSerial returns true if the ColumnDef has a SERIAL pseudo-type.
*/
bool
ColumnDefIsPseudoSerial(ColumnDef *column)
{
	/*
	 * Check for SERIAL pseudo-types, inspired from
	 * transformColumnDefinition().
	 */
	if (column->typeName
		&& list_length(column->typeName->names) == 1
		&& !column->typeName->pct_type)
	{
		char	   *typname = strVal(linitial(column->typeName->names));

		if (strcmp(typname, "smallserial") == 0 ||
			strcmp(typname, "serial2") == 0 ||
			strcmp(typname, "serial") == 0 ||
			strcmp(typname, "serial4") == 0 ||
			strcmp(typname, "bigserial") == 0 ||
			strcmp(typname, "serial8") == 0)
		{
			return true;
		}
	}

	return false;
}

/*
* ErrorIfTypeUnsupportedForIcebergTables throws an error if the given type is
* unsupported for Iceberg tables.
* It is mainly a wrapper around ErrorIfTypeUnsupportedForIcebergTablesInternal()
*/
void
ErrorIfTypeUnsupportedForIcebergTables(Oid typeOid, int32 typmod, char *columnName)
{
	int			level = 0;

	ErrorIfTypeUnsupportedForIcebergTablesInternal(typeOid, typmod, level, columnName);
}


/*
* We do not support:
* - numeric with precision > 38
* - table types
* - geometry types that are in arrays or composite types
*
* We use level to track the depth of the type. We do not support geometry types
* inside arrays or composite types.
*
* We pass top level column name to provide better error messages.
*/
static void
ErrorIfTypeUnsupportedForIcebergTablesInternal(Oid typeOid, int32 typmod, int level, char *columnName)
{
	/*
	 * Error if type is numeric and precision > 38 or scale > 38.
	 */
	if (typeOid == NUMERICOID)
	{
		ErrorIfTypeUnsupportedNumericForIcebergTables(typmod, columnName);
	}

	Oid			typrelid = get_typ_typrelid(typeOid);
	char		typtype = get_typtype(typeOid);

	if (typrelid != InvalidOid)
	{
		char		relkind = get_rel_relkind(typrelid);

		if (relkind != RELKIND_COMPOSITE_TYPE)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("pg_lake_iceberg: table types are not supported as columns"),
							errdetail("column name triggering the error: \"%s\"", columnName ? columnName : "null")));
	}

	if (level >= 1 && IsGeometryTypeId(typeOid))
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("pg_lake_iceberg: geometry types are not supported inside arrays, composite types or maps"),
						errdetail("column name triggering the error: \"%s\"", columnName ? columnName : "null")));
	}
	else if (level >= 1 && (typtype == TYPTYPE_MULTIRANGE || typtype == TYPTYPE_RANGE))
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("pg_lake_iceberg: range types are not supported inside arrays, composite types or maps"),
						errdetail("column name triggering the error: \"%s\"", columnName ? columnName : "null")));
	}

	/* now, recurse into arrays & composite types */
	if (type_is_array(typeOid))
	{
		Oid			elemType = get_element_type(typeOid);


		ErrorIfTypeUnsupportedForIcebergTablesInternal(elemType, typmod, level + 1, columnName);
	}
	else if (typtype == TYPTYPE_COMPOSITE)
	{
		TupleDesc	tupdesc = lookup_rowtype_tupdesc(typeOid, typmod);
		int			i;

		for (i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

			ErrorIfTypeUnsupportedForIcebergTablesInternal(attr->atttypid, attr->atttypmod, level + 1, columnName);
		}

		ReleaseTupleDesc(tupdesc);
	}
	else if (IsMapTypeOid(typeOid))
	{
		Oid			postgresTypeId = getBaseType(typeOid);

		/* Find the underlying element type from the array type */
		postgresTypeId = get_element_type(postgresTypeId);

		TypeCacheEntry *typEntry = lookup_type_cache(postgresTypeId, TYPECACHE_TUPDESC);

		/*
		 * If for some reason we aren't able to find the type in the typecache
		 * it's an error.
		 */
		if (!typEntry)
			return;
		TupleDesc	tupDesc = typEntry->tupDesc;

		if (!tupDesc)
			return;

		/*
		 * A map type is composed of an array of keys and an array of values,
		 * so a 2-column composite type.
		 */
		Assert(tupDesc->natts == 2);

		Form_pg_attribute keysAttribute = TupleDescAttr(tupDesc, 0);
		Form_pg_attribute valuesAttribute = TupleDescAttr(tupDesc, 1);

		Assert(strcmp(NameStr(keysAttribute->attname), "key") == 0);
		Assert(strcmp(NameStr(valuesAttribute->attname), "val") == 0);

		/*
		 * TODO: currently pg_map doesn't keep track of the typemods, so we
		 * cannot detect numerics in the map. See
		 * https://github.com/CrunchyData/priv-crunchy-extensions/issues/38.
		 */
		ErrorIfTypeUnsupportedForIcebergTablesInternal(keysAttribute->atttypid, keysAttribute->atttypmod, level + 1, columnName);
		ErrorIfTypeUnsupportedForIcebergTablesInternal(valuesAttribute->atttypid, valuesAttribute->atttypmod, level + 1, columnName);
	}
}


/*
 * ErrorIfTypeUnsupportedNumericForIcebergTables throws an error if the given
 * numeric type is unsupported for Iceberg tables.
 *
 * When unsupported_numeric_as_double GUC is on, all unsupported numerics
 * (including nested ones) are converted to float8 at CREATE TABLE time by
 * MaybeConvertUnsupportedNumericColumnsToDouble, so no error is needed.
 */
void
ErrorIfTypeUnsupportedNumericForIcebergTables(int32 typmod, char *columnName)
{
	if (UnsupportedNumericAsDouble)
		return;

	if (IsUnsupportedNumericForIceberg(NUMERICOID, typmod))
	{
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("numeric type is not supported on Iceberg tables"),
						errdetail("column name triggering the error: \"%s\"", columnName ? columnName : "null"),
						errhint("Use numeric(P,S) with precision <= %d and scale <= %d, "
								"or enable pg_lake_iceberg.unsupported_numeric_as_double "
								"to convert to double precision.",
								DUCKDB_MAX_NUMERIC_PRECISION,
								DUCKDB_MAX_NUMERIC_SCALE)));
	}
}

/*
 * ErrorIfNotInManagedStorageRegion throws an error if the given location is not in
 * the managed storage region.
 */
static void
ErrorIfNotInManagedStorageRegion(char *location)
{
	char	   *managedStorageRegion = GetManagedStorageRegion();

	/* if no managed storage region is specified, allow all regions */
	if (managedStorageRegion == NULL || *managedStorageRegion == '\0')
		return;

	char	   *bucketRegion = GetBucketRegion(location);

	/* if no bucket region can be detected, allow */
	if (bucketRegion == NULL || *bucketRegion == '\0')
		return;

	/* finally, check whether the bucket is in the managed storage region */
	if (strcmp(managedStorageRegion, bucketRegion) == 0)
		return;

	ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					errmsg("can only create Iceberg tables in region %s", managedStorageRegion),
					errdetail("bucket is in region %s", bucketRegion)));
}

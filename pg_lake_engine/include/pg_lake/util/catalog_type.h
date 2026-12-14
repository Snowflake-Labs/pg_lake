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

#pragma once

/* FDW name for iceberg_catalog servers */
#define ICEBERG_CATALOG_FDW_NAME "iceberg_catalog"

/*
* The allowed values for IcebergDefaultCatalog, case insensitive.
*
* These are the user-facing short names used as the catalog= option value
* on CREATE TABLE ... USING iceberg.  Internally they map to the
* prefixed built-in server names below; users never type the prefixed
* names directly.
*/
#define POSTGRES_CATALOG_NAME "postgres"
#define OBJECT_STORE_CATALOG_NAME "object_store"
#define REST_CATALOG_NAME "rest"
#define SNOWFLAKE_CATALOG_NAME "snowflake"

/*
 * Built-in iceberg_catalog server names.  Pre-created by the extension
 * upgrade script and exist purely as anchors for pg_depend edges and the
 * uniform server-lookup path.  All ALTER/DROP/RENAME on these names is
 * blocked (configuration for the built-in catalogs lives in GUCs).
 *
 * The prefix keeps them clear of names users are likely to have already
 * used (notably the very common "CREATE SERVER postgres FDW postgres_fdw").
 */
#define PG_LAKE_POSTGRES_CATALOG_SERVER_NAME     "pg_lake_postgres_catalog"
#define PG_LAKE_OBJECT_STORE_CATALOG_SERVER_NAME "pg_lake_object_store_catalog"
#define PG_LAKE_REST_CATALOG_SERVER_NAME         "pg_lake_rest_catalog"

/*
 * Option of a read-only external catalog table, a metadata-path table, or an
 * import from a metadata file: fold the Iceberg column and struct field names
 * to lowercase, as Postgres does for unquoted identifiers, so names stored
 * uppercase (as Snowflake does) need no quotes.
 */
#define LOWERCASE_COLUMN_NAMES_OPTION "lowercase_column_names"

typedef enum IcebergCatalogType
{
	NONE_CATALOG = 0,

	/* catalog='postgres' */
	POSTGRES_CATALOG = 1,

	/*
	 * catalog='rest' (or its alias 'snowflake'), read_only=True Always treat
	 * like external iceberg table, read the metadata location from the
	 * external catalog and never modify.
	 */
	REST_CATALOG_READ_ONLY = 2,

	/*
	 * catalog='rest', read_only=False Treat like internal iceberg table, use
	 * all the catalog tables like lake_table.files.
	 */
	REST_CATALOG_READ_WRITE = 3,

	/*
	 * Similar to REST_CATALOG_READ_ONLY, but using an object store compatible
	 * API instead of a REST catalog server.
	 */
	OBJECT_STORE_READ_ONLY = 4,

	/*
	 * Similar to REST_CATALOG_READ_WRITE, but using an object store
	 * compatible API instead of a REST catalog server.
	 */
	OBJECT_STORE_READ_WRITE = 5,

	/*
	 * catalog='rest', managed=False: the REST catalog is the authority, as
	 * for REST_CATALOG_READ_ONLY: we keep only a pointer to the catalog table
	 * and read every snapshot from the catalog. Unlike
	 * REST_CATALOG_READ_ONLY, pg_lake can write it, by committing a child of
	 * the snapshot it read.
	 */
	REST_CATALOG_EXTERNAL_READ_WRITE = 6
} IcebergCatalogType;

/*
 * Option of a REST catalog table, false when its state lives only in the
 * catalog, see REST_CATALOG_EXTERNAL_READ_WRITE.  A read_only table is never
 * managed.
 */
#define MANAGED_CATALOG_TABLE_OPTION "managed"

/*
 * IsExternalRestCatalogType returns whether a table of the given type is
 * owned by its REST catalog, so its metadata comes from the catalog rather
 * than from our catalogs.
 */
static inline bool
IsExternalRestCatalogType(IcebergCatalogType catalogType)
{
	return catalogType == REST_CATALOG_READ_ONLY ||
		catalogType == REST_CATALOG_EXTERNAL_READ_WRITE;
}

extern PGDLLEXPORT IcebergCatalogType GetIcebergCatalogType(Oid relationId);
extern PGDLLEXPORT bool HasRestCatalogTableOption(List *options);
extern PGDLLEXPORT bool HasObjectStoreCatalogTableOption(List *options);
extern PGDLLEXPORT bool HasReadOnlyOption(List *options);
extern PGDLLEXPORT bool HasUnmanagedCatalogTableOption(List *options);
extern PGDLLEXPORT bool HasLowercaseColumnNamesOption(List *options);
extern PGDLLEXPORT bool LowercasesColumnNames(Oid relationId);
extern PGDLLEXPORT bool IsCatalogOwnedByExtension(const char *catalog);
extern PGDLLEXPORT bool IsRestCatalog(const char *catalog);
extern PGDLLEXPORT const char *ResolveCatalogServerName(const char *catalog);
extern PGDLLEXPORT const char *ResolveRelationCatalogServerName(Oid relationId,
																const char *catalog);
extern PGDLLEXPORT bool IsBuiltinCatalogServerName(const char *serverName);

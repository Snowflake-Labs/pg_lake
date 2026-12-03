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

/*
 * Functions for generating query for writing data via pgduck server.
 */
#include "postgres.h"
#include "catalog/pg_type_d.h"

#include "access/tupdesc.h"
#include "commands/defrem.h"
#include "common/string.h"
#include "pg_lake/csv/csv_options.h"
#include "pg_lake/copy/copy_format.h"
#include "pg_lake/data_file/data_file_stats.h"
#include "pg_lake/extensions/postgis.h"
#include "pg_lake/parquet/field.h"
#include "pg_lake/parquet/geoparquet.h"
#include "pg_lake/parsetree/options.h"
#include "pg_lake/pgduck/keywords.h"
#include "pg_lake/pgduck/numeric.h"
#include "pg_lake/pgduck/read_data.h"
#include "pg_lake/pgduck/map.h"
#include "pg_lake/pgduck/type.h"
#include "pg_lake/pgduck/iceberg_query_validation.h"
#include "pg_lake/pgduck/duckdb_identifier.h"
#include "pg_lake/pgduck/write_data.h"
#include "pg_lake/util/numeric.h"
#include "pg_lake/util/s3_reader_utils.h"
#include "nodes/pg_list.h"
#include "utils/builtins.h"
#include "pg_lake/pgduck/parse_struct.h"
#include "utils/lsyscache.h"

static DuckDBTypeInfo ChooseDuckDBEngineTypeForWrite(PGType postgresType,
													 CopyDataFormat destinationFormat);
static void AppendNamedFields(StringInfo map, DataFileSchema * schema, bool duckNames);
static void AppendFieldIdValue(StringInfo map, Field * field, int fieldId);
static const char *ParquetVersionToString(ParquetVersion version);

static DuckDBTypeInfo VARCHAR_TYPE =
{
	DUCKDB_TYPE_VARCHAR, false, "VARCHAR",
};

int			TargetRowGroupSizeMB = DEFAULT_TARGET_ROW_GROUP_SIZE_MB;
int			DefaultParquetVersion = PARQUET_VERSION_V1;


/*
 * NoCacheDestinationPath prefixes destinationPath with the "nocache" marker
 * when skipCacheOnWrite is set, telling the pgduck caching filesystem to skip
 * cache-on-write for a file this instance writes but never reads back.
 */
char *
NoCacheDestinationPath(char *destinationPath, bool skipCacheOnWrite)
{
	if (!skipCacheOnWrite)
		return destinationPath;

	return psprintf("%s%s", NO_CACHE_URL_PREFIX, destinationPath);
}


/*
 * StripNoCachePrefixFromStats removes the "nocache" prefix DuckDB echoes back
 * into the returned file paths (return_stats repeats the COPY destination
 * verbatim) so callers persist the real object-store path.
 */
void
StripNoCachePrefixFromStats(StatsCollector * statsCollector, bool skipCacheOnWrite)
{
	if (!skipCacheOnWrite || statsCollector == NULL)
		return;

	size_t		prefixLen = strlen(NO_CACHE_URL_PREFIX);
	ListCell   *statsCell = NULL;

	foreach(statsCell, statsCollector->dataFileStats)
	{
		DataFileStats *fileStats = lfirst(statsCell);

		if (fileStats->dataFilePath != NULL &&
			strncmp(fileStats->dataFilePath, NO_CACHE_URL_PREFIX, prefixLen) == 0)
			fileStats->dataFilePath = pstrdup(fileStats->dataFilePath + prefixLen);
	}
}


/*
 * ConvertCSVFileTo copies and converts a CSV file at source path to
 * the destinationPath.
 *
 * The CSV was generated using COPY ... TO '<csvFilePath>'
 *
 * skipCacheOnWrite is forwarded to WriteQueryResultTo; see its comment.
 */
StatsCollector *
ConvertCSVFileTo(char *csvFilePath, TupleDesc csvTupleDesc, int maxLineSize,
				 char *destinationPath,
				 CopyDataFormat destinationFormat,
				 CopyDataCompression destinationCompression,
				 List *formatOptions,
				 DataFileSchema * schema,
				 List *leafFields,
				 bool skipCacheOnWrite)
{
	StringInfoData command;

	initStringInfo(&command);

	/* project columns into target format */
	appendStringInfo(&command, "SELECT %s FROM ",
					 TupleDescToProjectionListForWrite(csvTupleDesc, destinationFormat,
													   schema));

	/* build the read_csv(...) clause */
	char	   *columnsMap = NULL;

	if (csvTupleDesc != NULL && csvTupleDesc->natts > 0)
		columnsMap = TupleDescToColumnMapForWrite(csvTupleDesc, destinationFormat,
												  schema);

	bool		includeHeader = true;

	AppendReadCSVClause(&command, csvFilePath, maxLineSize, columnsMap,
						InternalCSVReadOptions(includeHeader));

	bool		queryHasRowIds = false;

	/*
	 * CSV data is already clamped by WriteInsertRecord and converted to
	 * struct for Iceberg
	 */
	return WriteQueryResultTo(command.data,
							  destinationPath,
							  destinationFormat,
							  destinationCompression,
							  formatOptions,
							  queryHasRowIds,
							  schema,
							  csvTupleDesc,
							  leafFields,
							  ICEBERG_OOR_NONE,
							  ICEBERG_COMPAT_AUTO /* compatibilityMode */ ,
							  false /* wrapNativeTypes */ ,
							  NIL /* partitionByExprs */ ,
							  false /* useSessionTimeZone */ ,
							  skipCacheOnWrite);
}


/*
 * WriteQueryResultTo takes the result of a query and writes to
 * destinationPath. There may be multiple files if file_size_bytes
 * is specified in formatOptions.
 *
 * Pass useSessionTimeZone=true when the query evaluates user expressions.
 */
StatsCollector *
WriteQueryResultTo(char *query,
				   char *destinationPath,
				   CopyDataFormat destinationFormat,
				   CopyDataCompression destinationCompression,
				   List *formatOptions,
				   bool queryHasRowId,
				   DataFileSchema * schema,
				   TupleDesc queryTupleDesc,
				   List *leafFields,
				   IcebergOutOfRangePolicy outOfRangePolicy,
				   IcebergCompatibilityMode compatibilityMode,
				   bool wrapNativeTypes,
				   List *partitionByExprs,
				   bool useSessionTimeZone,
				   bool skipCacheOnWrite)
{
	ErrorOnNestedCaseCollision(schema);

	if (outOfRangePolicy != ICEBERG_OOR_NONE)
	{
		query = IcebergWrapQueryWithErrorOrClampChecks(query, queryTupleDesc,
													   outOfRangePolicy,
													   queryHasRowId,
													   schema);
	}

	query = IcebergWrapQueryWithSizeClampChecks(query, queryTupleDesc,
												compatibilityMode,
												outOfRangePolicy,
												queryHasRowId,
												schema);

	if (destinationFormat == DATA_FORMAT_ICEBERG)
	{
		/*
		 * Storage->surface divergence casts are always applied: they reflect
		 * the destination's persisted storage types and are a no-op unless
		 * the schema actually diverges for some leaf.  Native temporal encode
		 * (INTERVAL/TIMETZ) is additionally gated by wrapNativeTypes: some
		 * callers (the change-log CSV path) hand us a query whose temporal
		 * columns were already normalized to their Iceberg struct shape
		 * upstream.  Both kinds run in a single traversal.
		 */
		int			rewriteKinds = ICEBERG_REWRITE_STORAGE_CAST;

		if (wrapNativeTypes)
			rewriteKinds |= ICEBERG_REWRITE_NATIVE_ENCODE;

		query = IcebergWrapQueryWithRewrites(query, queryTupleDesc,
											 queryHasRowId, rewriteKinds, schema);
	}

	/*
	 * If partition expressions are given, wrap the (already validated) query
	 * with synthetic partition columns. This must happen AFTER the validation
	 * and interval wrappers, because those reconstruct the SELECT list from
	 * queryTupleDesc and would drop any extra columns added earlier.
	 */
	if (partitionByExprs != NIL)
	{
		StringInfoData wrapped;

		initStringInfo(&wrapped);
		appendStringInfoString(&wrapped, "SELECT *");

		int			partIndex = 0;
		ListCell   *exprCell = NULL;

		foreach(exprCell, partitionByExprs)
		{
			char	   *expr = strVal(lfirst(exprCell));

			appendStringInfo(&wrapped, ", %s AS " PARTITION_COLUMN_PREFIX "%d", expr, partIndex);
			partIndex++;
		}

		appendStringInfo(&wrapped, " FROM (%s) __partitioned_source", query);
		query = wrapped.data;
	}

	StringInfoData command;

	initStringInfo(&command);

	/*
	 * When skipCacheOnWrite is set the caller has marked this table's data
	 * files as never read back through pgduck on this instance, so prefix the
	 * COPY destination with "nocache" to keep the caching filesystem from
	 * spending local cache space on them.  The prefix is a pgduck-side
	 * artifact only; StripNoCachePrefixFromStats removes it from the returned
	 * file paths below before they reach the catalog/manifest.
	 */
	char	   *copyDestination = NoCacheDestinationPath(destinationPath, skipCacheOnWrite);

	appendStringInfo(&command, "COPY (%s) TO %s",
					 query,
					 quote_literal_cstr(copyDestination));

	/* start WITH options */
	appendStringInfoString(&command, " WITH (");

	/*
	 * Iceberg data files are Parquet, so use "parquet" as the DuckDB format
	 * name for both DATA_FORMAT_PARQUET and DATA_FORMAT_ICEBERG.
	 */
	const char *formatName = (destinationFormat == DATA_FORMAT_ICEBERG) ?
		"parquet" : CopyDataFormatToName(destinationFormat);

	appendStringInfo(&command, "format %s",
					 quote_literal_cstr(formatName));

	switch (destinationFormat)
	{
		case DATA_FORMAT_ICEBERG:
		case DATA_FORMAT_PARQUET:
			{
				if (destinationCompression == DATA_COMPRESSION_NONE)
				{
					/* Parquet format uses uncompressed instead of none */
					appendStringInfo(&command, ", compression 'uncompressed'");
					break;
				}
				else
				{

					const char *compressionName =
						CopyDataCompressionToName(destinationCompression);

					appendStringInfo(&command, ", compression %s",
									 quote_literal_cstr(compressionName));
				}

				ListCell   *optionCell = NULL;

				foreach(optionCell, formatOptions)
				{
					DefElem    *option = lfirst(optionCell);

					if (strcmp(option->defname, "file_size_bytes") == 0)
					{
						char	   *fileSizeStr = defGetString(option);

						appendStringInfo(&command, ", file_size_bytes %s",
										 quote_literal_cstr(fileSizeStr));
					}
				}

				if (schema != NULL)
				{
					appendStringInfoString(&command, ", field_ids {");
					AppendFields(&command, schema);

					if (queryHasRowId)
						appendStringInfo(&command, ", '_row_id' : %d", ICEBERG_ROWID_FIELD_ID);

					appendStringInfoString(&command, "}");
				}

				if (queryTupleDesc != NULL)
				{
					char	   *geoParquetMeta =
						GetGeoParquetMetadataForTupleDesc(queryTupleDesc, schema);

					if (geoParquetMeta != NULL)
					{
						appendStringInfo(&command, ", kv_metadata { geo: %s }",
										 quote_literal_cstr(geoParquetMeta));
					}
				}

				if (TargetRowGroupSizeMB > 0)
				{
					/*
					 * When writing Parquet files, a single row group per
					 * thread must fit in memory uncompressed. Hence, set
					 * row_group_size_bytes to 128MB.
					 * https://github.com/duckdb/duckdb/issues/16078#issuecomment-2644985411
					 *
					 * duckdb also uses row_group_size which is set to 122880
					 * rows by default. If row_group_size hits the limit
					 * before row_group_size_bytes, it will be used instead.
					 *
					 * row_group_size_bytes also requires
					 * preserve_insertion_order=false.
					 */
					appendStringInfo(&command, ", row_group_size_bytes '%dMB'", TargetRowGroupSizeMB);
				}

				appendStringInfo(&command, ", parquet_version '%s'",
								 ParquetVersionToString(DefaultParquetVersion));

				appendStringInfo(&command, ", return_stats");

				break;
			}

		case DATA_FORMAT_JSON:
			{
				if (destinationCompression == DATA_COMPRESSION_SNAPPY)
				{
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									errmsg("pg_lake_copy: snappy compression is not "
										   "supported for JSON format")));
				}

				const char *compressionName =
					CopyDataCompressionToName(destinationCompression);

				appendStringInfo(&command, ", compression %s",
								 quote_literal_cstr(compressionName));

				/* FORCE_ARRAY maps to DuckDB's ARRAY (single JSON array). */
				if (GetBoolOption(formatOptions, "force_array", false))
					appendStringInfoString(&command, ", array true");

				break;
			}

		case DATA_FORMAT_CSV:
			{
				if (destinationCompression == DATA_COMPRESSION_SNAPPY)
				{
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									errmsg("pg_lake_copy: snappy compression is not "
										   "supported for CSV format")));
				}

				const char *compressionName =
					CopyDataCompressionToName(destinationCompression);

				appendStringInfo(&command, ", compression %s",
								 quote_literal_cstr(compressionName));

				/*
				 * We normalize the list of options to include default values
				 * for all options, unless auto_detect is on, in which case we
				 * only include the explicitly defined ones.
				 */
				List	   *csvOptions = NormalizedExternalCSVOptions(formatOptions);

				ListCell   *optionCell = NULL;

				foreach(optionCell, csvOptions)
				{
					DefElem    *option = lfirst(optionCell);

					if (strcmp(option->defname, "header") == 0)
					{
						CopyHeaderChoice choice =
							GetCopyHeaderChoice(option, true);

						appendStringInfo(&command, ", header %s",
										 choice == COPY_HEADER_FALSE ? "false" : "true");
					}
					else if (strcmp(option->defname, "delimiter") == 0)
					{
						char	   *delimiter = defGetString(option);

						appendStringInfo(&command, ", delim %s",
										 quote_literal_cstr(delimiter));
					}
					else if (strcmp(option->defname, "quote") == 0)
					{
						char	   *quote = defGetString(option);

						appendStringInfo(&command, ", quote %s",
										 quote_literal_cstr(quote));
					}
					else if (strcmp(option->defname, "escape") == 0)
					{
						char	   *escape = defGetString(option);

						appendStringInfo(&command, ", escape %s",
										 quote_literal_cstr(escape));
					}
					else if (strcmp(option->defname, "null") == 0)
					{
						char	   *null = defGetString(option);

						appendStringInfo(&command, ", nullstr %s",
										 quote_literal_cstr(null));
					}
					else if (strcmp(option->defname, "force_quote") == 0)
					{
						if (option->arg && IsA(option->arg, A_Star))
						{
							appendStringInfoString(&command, ", force_quote *");
						}
						else if (option->arg && IsA(option->arg, List))
						{
							appendStringInfoString(&command, ", force_quote (");

							List	   *columnNameList = castNode(List, option->arg);;
							ListCell   *columnNameCell = NULL;
							int			columnIndex = 0;

							foreach(columnNameCell, columnNameList)
							{
								char	   *columnName = strVal(lfirst(columnNameCell));

								/* add comma after first column */
								appendStringInfo(&command, "%s%s",
												 columnIndex > 0 ? ", " : "",
												 duckdb_quote_identifier(columnName));

								columnIndex++;
							}

							appendStringInfoString(&command, ")");
						}
					}
				}

				break;
			}

		default:
			elog(ERROR, "unexpected format: %s", formatName);
	}

	/* add PARTITION_BY if partitioning expressions were specified */
	if (partitionByExprs != NIL)
	{
		appendStringInfoString(&command, ", PARTITION_BY (");

		int			numExprs = list_length(partitionByExprs);

		for (int i = 0; i < numExprs; i++)
		{
			if (i > 0)
				appendStringInfoString(&command, ", ");

			appendStringInfo(&command, PARTITION_COLUMN_PREFIX "%d", i);
		}

		appendStringInfoString(&command, ")");

		/*
		 * Disable Hive-style directory naming (col=val/) since we extract
		 * partition values from the partition_keys MAP, not from file paths.
		 * This avoids issues with long text values causing HTTP 400 errors
		 * and percent-encoding in directory names.
		 */
		appendStringInfoString(&command, ", WRITE_PARTITION_COLUMNS false"
							   ", HIVE_FILE_PATTERN false");
	}

	/* end WITH options */
	appendStringInfoString(&command, ")");

	StatsCollector *statsCollector =
		ExecuteCopyToCommandOnPGDuckConnection(command.data,
											   leafFields,
											   schema,
											   destinationPath,
											   destinationFormat,
											   useSessionTimeZone);

	StripNoCachePrefixFromStats(statsCollector, skipCacheOnWrite);

	return statsCollector;
}


/*
 * TupleDescToProjectionList converts a PostgreSQL tuple descriptor to
 * projection list in string form that can be used for writes.
 */
char *
TupleDescToProjectionListForWrite(TupleDesc tupleDesc, CopyDataFormat destinationFormat,
								  DataFileSchema * schema)
{
	Assert(tupleDesc != NULL);

	StringInfoData projection;

	initStringInfo(&projection);

	bool		hasColumns = false;
	bool		hasCollision = DataFileSchemaHasCaseCollision(schema);

	for (int attnum = 1; attnum <= tupleDesc->natts; attnum++)
	{
		Form_pg_attribute column = TupleDescAttr(tupleDesc, attnum - 1);

		if (column->attisdropped)
			continue;

		char	   *columnName = DuckDBNameForColumn(schema, NameStr(column->attname),
													 hasCollision);
		Oid			columnTypeId = column->atttypid;

		if (hasColumns)
			appendStringInfoString(&projection, ", ");

		/*
		 * TimeTZ is stored as TIME (UTC-normalized) in Iceberg. We convert to
		 * UTC in PGDuckSerialize, so DuckDB should parse as TIME.
		 */
		if (columnTypeId == TIMETZOID && destinationFormat == DATA_FORMAT_ICEBERG)
			appendStringInfo(&projection, "CAST(%s AS TIME) AS ",
							 duckdb_quote_identifier(columnName));

		/*
		 * In case of geometry, we write WKT in csv_writer.c and parse it as
		 * GEOMETRY via read_csv. Just before writing to the destination, we
		 * convert to a form that makes sense for the destination format,
		 * namely WKB blob in Parquet and GeoJSON in JSON.
		 *
		 * We deliberately do not hand DuckDB a native GEOMETRY here, even
		 * though its GeoParquet writer could then record the SRID as a CRS.
		 * The read side sets the CRS back to empty, so nothing consumes it
		 * yet, while writing it costs us the ESRI 10xxxx SRID blocks, which
		 * have no PROJJSON definition and are rejected outright, and a second
		 * "geo" footer key next to the one we write ourselves.
		 *
		 * In case of CSV we preserve the WKT as written by csv_writer.c
		 */
		if (IsGeometryTypeId(columnTypeId))
		{
			if (destinationFormat == DATA_FORMAT_PARQUET ||
				destinationFormat == DATA_FORMAT_ICEBERG)
				appendStringInfo(&projection, "ST_AsWKB(%s) AS ",
								 duckdb_quote_identifier(columnName));
			else if (destinationFormat == DATA_FORMAT_JSON)
				appendStringInfo(&projection, "ST_AsGeoJSON(%s) AS ",
								 duckdb_quote_identifier(columnName));
		}
		appendStringInfo(&projection, "%s",
						 duckdb_quote_identifier(columnName));

		hasColumns = true;
	}

	if (!hasColumns)
		/* no columns, fall back to SELECT * */
		return "*";

	return projection.data;
}


/*
 * TupleDescToColumnMapForWrite converts a PostgreSQL tuple descriptor to
 * a DuckDB columns map in string form.
 */
char *
TupleDescToColumnMapForWrite(TupleDesc tupleDesc, CopyDataFormat destinationFormat,
							 DataFileSchema * schema)
{
	StringInfoData map;

	initStringInfo(&map);

	bool		hasColumns = false;

	appendStringInfoString(&map, "{");

	bool		hasCollision = DataFileSchemaHasCaseCollision(schema);

	for (int attnum = 1; attnum <= tupleDesc->natts; attnum++)
	{
		Form_pg_attribute column = TupleDescAttr(tupleDesc, attnum - 1);

		if (column->attisdropped)
			continue;

		char	   *columnName = NameStr(column->attname);
		Oid			columnTypeId = column->atttypid;
		int			columnTypeMod = column->atttypmod;
		DuckDBTypeInfo duckdbType = ChooseDuckDBEngineTypeForWrite(
																   MakePGType(columnTypeId, columnTypeMod),
																   destinationFormat);

		appendStringInfo(&map, "%s%s:%s",
						 hasColumns ? "," : "",
						 quote_literal_cstr(DuckDBNameForColumn(schema, columnName,
																hasCollision)),
						 quote_literal_cstr(duckdbType.typeName));

		hasColumns = true;
	}

	appendStringInfoString(&map, "}");

	return map.data;
}


/*
 * AppendFields appends comma-separated mappings from
 * a field name to a field ID to a DuckDB map in string form.
 */
void
AppendFields(StringInfo map, DataFileSchema * schema)
{
	AppendNamedFields(map, schema, true);
}


/* Only top-level fields get DuckDB names; nested fields keep their Iceberg names. */
static void
AppendNamedFields(StringInfo map, DataFileSchema * schema, bool duckNames)
{
	bool		addComma = false;
	bool		hasCollision = duckNames && DataFileSchemaHasCaseCollision(schema);

	for (size_t fieldIdx = 0; fieldIdx < schema->nfields; fieldIdx++)
	{
		DataFileSchemaField *field = &schema->fields[fieldIdx];
		const char *fieldName = duckNames ?
			DuckDBNameForFieldId(field->name, field->id, hasCollision) :
			(field->name != NULL ? field->name : "");

		appendStringInfo(map, "%s%s: ",
						 addComma ? ", " : "",
						 quote_literal_cstr(fieldName));

		AppendFieldIdValue(map, field->type, field->id);

		addComma = true;
	}
}


/*
 * AppendFieldIdValue appends a field ID to a DuckDB map in string form.
 * The field ID is either a number or another map containing the field
 * ID for the current field and the subfields.
 *
 * https://duckdb.org/docs/sql/statements/copy
 */
static void
AppendFieldIdValue(StringInfo fieldIdsStr, Field * field, int fieldId)
{
#define CURRENT_FIELD_ID "__duckdb_field_id"

	switch (field->type)
	{
		case FIELD_TYPE_SCALAR:
			appendStringInfo(fieldIdsStr, "%d", fieldId);
			break;

		case FIELD_TYPE_LIST:
			appendStringInfo(fieldIdsStr, "{" CURRENT_FIELD_ID ": %d", fieldId);

			FieldList  *listField = &field->field.list;

			appendStringInfoString(fieldIdsStr, ", element: ");
			AppendFieldIdValue(fieldIdsStr, listField->element, listField->elementId);

			appendStringInfoString(fieldIdsStr, "}");

			break;

		case FIELD_TYPE_MAP:
			appendStringInfo(fieldIdsStr, "{" CURRENT_FIELD_ID ": %d", fieldId);

			FieldMap   *mapField = &field->field.map;

			appendStringInfoString(fieldIdsStr, ", key: ");
			AppendFieldIdValue(fieldIdsStr, mapField->key, mapField->keyId);
			appendStringInfoString(fieldIdsStr, ", value: ");
			AppendFieldIdValue(fieldIdsStr, mapField->value, mapField->valueId);

			appendStringInfoString(fieldIdsStr, "}");

			break;

		case FIELD_TYPE_STRUCT:
			appendStringInfo(fieldIdsStr, "{" CURRENT_FIELD_ID ": %d", fieldId);

			DataFileSchema *structField = &field->field.structType;

			appendStringInfoString(fieldIdsStr, ", ");
			AppendNamedFields(fieldIdsStr, structField, false);

			appendStringInfoString(fieldIdsStr, "}");
			break;
	}
}


/*
 * ParquetVersionToString converts a ParquetVersion to a string.
 */
static const char *
ParquetVersionToString(ParquetVersion version)
{
	switch (version)
	{
		case PARQUET_VERSION_V1:
			return "V1";

		case PARQUET_VERSION_V2:
			return "V2";

		default:
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("unexpected parquet version: %d", version)));
	}

	return NULL;
}


/*
 * ChooseDuckDBEngineTypeForWrite obtains a DuckDB type name for a given postgres
 * type, and codifies some of our limitations around arrays and decimals.
 *
 * NOTE: This function should stay in sync with ShouldUseDuckSerialization where
 * we decide how to write the values to the intermediate CSV. Here we decide how
 * DuckDB should parse those values. In particular, the format emitted by csv_writer.c
 * should be parseable by read_csv() when using the type decided by this function.
 */
static DuckDBTypeInfo
ChooseDuckDBEngineTypeForWrite(PGType postgresType,
							   CopyDataFormat destinationFormat)
{
	/*
	 * We prefer to treat all fields as text when writing CSV to preserve
	 * PostgreSQL serialization format.
	 */
	if (destinationFormat == DATA_FORMAT_CSV)
		return VARCHAR_TYPE;

	int32		postgresTypeMod = postgresType.postgresTypeMod;
	char	   *typeModifier = "";

	/*
	 * Unwrap domain types so that e.g. a domain over bytea is written as BLOB
	 * rather than falling through to VARCHAR.
	 *
	 * This happens before we look for an array type, because a domain over an
	 * array type (e.g. CREATE DOMAIN ints AS int[]) is an array itself, which
	 * get_element_type would not see.
	 *
	 * Map types are domains too, and ResolveDomainBaseTypeAndTypmod leaves
	 * them alone only while the map type is the outermost type. A domain over
	 * a map still resolves past it to the underlying key/value array, so it
	 * is stored as a list of structs rather than an Iceberg map; see the note
	 * on stepwise resolution in compatibility_mode.c.
	 *
	 * The type modifier comes along, because a domain column has atttypmod -1
	 * and a domain over numeric(10,2) would otherwise look unbounded.
	 */
	postgresType.postgresTypeOid = ResolveDomainBaseTypeAndTypmod(postgresType.postgresTypeOid,
																  &postgresTypeMod);

	Oid			elementTypeId = get_element_type(postgresType.postgresTypeOid);
	bool		isArrayType = OidIsValid(elementTypeId);

	/*
	 * We can handle an array by treating the element type like the type that
	 * was passed in from here on out an add [] to the type name in the end.
	 * The element type can be a domain as well (e.g. a bytea domain).
	 */
	if (isArrayType)
		postgresType.postgresTypeOid = ResolveDomainBaseTypeAndTypmod(elementTypeId,
																	  &postgresTypeMod);

	postgresType.postgresTypeMod = postgresTypeMod;

	DuckDBType	duckTypeId = GetDuckDBTypeForPGType(postgresType);

	if (duckTypeId == DUCKDB_TYPE_INVALID)
	{
		/*
		 * Treat any type that does not have a DuckDB equivalent as text.
		 */
		duckTypeId = DUCKDB_TYPE_VARCHAR;
	}
	else if (duckTypeId == DUCKDB_TYPE_DECIMAL)
	{
		/*
		 * PostgreSQL supports up to 1000 digits in numeric fields, while
		 * DuckDB supports up to 38.
		 *
		 * To make sure we do not break the limit, emit large numeric as text.
		 * Other systems might not understand that as numeric, but PostgreSQL
		 * can still parse it.
		 *
		 * https://duckdb.org/docs/sql/data_types/overview
		 * https://www.postgresql.org/docs/current/datatype-numeric.html#DATATYPE-NUMERIC-DECIMAL
		 */
		int			precision = -1;
		int			scale = -1;

		GetDuckdbAdjustedPrecisionAndScaleFromNumericTypeMod(postgresTypeMod, &precision, &scale);

		if (CanPushdownNumericToDuckdb(precision, scale))
		{
			/*
			 * happy case: we can map to DECIMAL(precision, scale)
			 */
			typeModifier = psprintf("(%d,%d)", precision, scale);
			duckTypeId = DUCKDB_TYPE_DECIMAL;
		}
		else
		{
			/* explicit precision which is too big for us */
			duckTypeId = DUCKDB_TYPE_VARCHAR;
		}
	}
	else if (duckTypeId == DUCKDB_TYPE_TIME_TZ && destinationFormat == DATA_FORMAT_ICEBERG)
	{
		/*
		 * Iceberg only has a "time" type (no timezone). We convert timetz
		 * values to UTC in PGDuckSerialize, so DuckDB should parse as TIME.
		 */
		duckTypeId = DUCKDB_TYPE_TIME;
	}
	else if (duckTypeId == DUCKDB_TYPE_BLOB && destinationFormat == DATA_FORMAT_JSON)
	{
		/*
		 * We map bytea to text in JSON, because DuckDB's bytea text format is
		 * subtly different from PostgreSQL. It needs a separate \x for every
		 * 2 hex characters, otherwise it interprets the characters as ASCII
		 * bytes, so something like \xabab would be interpreted differently
		 * between PG and DuckDB
		 *
		 * This corresponds to ShouldUseDuckSerialization in csv_writer.c
		 */
		duckTypeId = DUCKDB_TYPE_VARCHAR;
		isArrayType = false;
	}
	else if (duckTypeId == DUCKDB_TYPE_INTERVAL && destinationFormat == DATA_FORMAT_ICEBERG)
	{
		/*
		 * Iceberg does not have a native interval type. We store intervals as
		 * struct(months BIGINT, days BIGINT, microseconds BIGINT) in both the
		 * Iceberg metadata and Parquet data files. For plain Parquet files,
		 * DuckDB uses its native INTERVAL type.
		 */
		char	   *intervalTypeName =
			psprintf("STRUCT(months BIGINT, days BIGINT, microseconds BIGINT)%s",
					 isArrayType ? "[]" : "");
		DuckDBTypeInfo typeInfo = {
			.typeId = DUCKDB_TYPE_STRUCT,
			.typeName = intervalTypeName,
			.isArrayType = isArrayType,
		};

		return typeInfo;
	}

	/*
	 * In case of both JSON and Parquet, composites/arrays/maps are serialized
	 * in a DuckDB- compatible format by csv_writer.c and parsed into the
	 * native DuckDB struct/list/map types by read_csv(). When writing to JSON
	 * they become JSON objects/array, and when writing to Parquet they are
	 * converted to native Parquet structures. That behaviour seems desirable
	 * for us as well, so we do not do any special processing other than
	 * emitting the appropriate type name/definition.
	 */

	char	   *typeName;

	if (duckTypeId == DUCKDB_TYPE_STRUCT || duckTypeId == DUCKDB_TYPE_MAP)
	{
		/* generate field names for struct/map */
		const char *structDef =
			GetFullDuckDBTypeNameForPGType(postgresType, destinationFormat);

		typeName = psprintf("%s%s", structDef, isArrayType ? "[]" : "");
	}
	else
		typeName = psprintf("%s%s%s",
							GetDuckDBTypeName(duckTypeId),
							typeModifier,
							isArrayType ? "[]" : "");

	DuckDBTypeInfo typeInfo = {
		.typeId = duckTypeId,
		.typeName = typeName,
		.isArrayType = isArrayType
	};

	return typeInfo;
}

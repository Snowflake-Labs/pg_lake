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
 * Functions for generating query for reading data from pgduck server.
 */
#include "postgres.h"
#include "catalog/pg_type_d.h"

#include <inttypes.h>

#include "commands/defrem.h"
#include "common/string.h"
#include "pg_lake/csv/csv_options.h"
#include "pg_lake/parsetree/options.h"
#include "pg_lake/parquet/field.h"
#include "pg_lake/pgduck/gdal.h"
#include "pg_lake/pgduck/keywords.h"
#include "pg_lake/pgduck/numeric.h"
#include "pg_lake/pgduck/client.h"
#include "pg_lake/pgduck/duckdb_identifier.h"
#include "pg_lake/pgduck/read_data.h"
#include "pg_lake/pgduck/struct_conversion.h"
#include "pg_lake/pgduck/type.h"
#include "pg_lake/pgduck/map.h"
#include "pg_lake/util/numeric.h"
#include "nodes/parsenodes.h"
#include "nodes/makefuncs.h"
#include "nodes/pg_list.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "access/htup_details.h"
#include "utils/typcache.h"
#include "pg_extension_base/pg_compat.h"


/* the type of the nested fields of a column in read_parquet's schema */
#define NESTED_FIELDS_TYPE \
	"STRUCT(parent_id INTEGER, field_id INTEGER, name VARCHAR, names VARCHAR[])[]"

/* where TupleDescToAliasList puts the _filename column */
typedef enum FilenameAlias
{
	FILENAME_ALIAS_IN_ORDER,
	FILENAME_ALIAS_FIRST,
	FILENAME_ALIAS_NONE
}			FilenameAlias;


static char *ReadDataSourceFunction(List *sourcePaths,
									uint64 sourceRowCount,
									CopyDataFormat sourceFormat,
									CopyDataCompression sourceCompression,
									TupleDesc expectedDesc,
									List *formatOptions,
									DataFileSchema * schema,
									DataFileSchema * scanNameSchema,
									const char *fileConstants,
									bool preferVarchar,
									ReadRowLocationMode emitRowLocation,
									bool emitRowId);
static char *BuildParquetSchema(DataFileSchema * schema, bool emitRowId);
static char *MappedNamesToDuckDBList(List *names);
static char *NestedFieldsToDuckDBList(Field * field, int fieldId);
static void AppendNestedFields(StringInfo list, Field * field, int parentId);
static void AppendNestedField(StringInfo list, int parentId, int fieldId, const char *name,
							  List *names);
static char *GetSchemaType(Field * mapping);
static const char *IcebergScalarTypeNameToDuckDBTypeName(const char *icebergTypeName);
static char *ReadEmptyDataSource(TupleDesc tupleDesc, CopyDataFormat format,
								 bool preferVarchar,
								 ReadRowLocationMode emitRowLocation,
								 DataFileSchema * scanNameSchema);
static char *TupleDescToDuckDBColumnsArray(TupleDesc tupleDesc, bool skipFilename);
static char *TupleDescToAliasList(TupleDesc tupleDesc, DataFileSchema * nameSchema,
								  FilenameAlias filenameAlias);
static bool HasFilenameColumn(TupleDesc tupleDesc);
static bool HasDroppedColumn(TupleDesc tupleDesc);
static bool ScanReturnsFileColumns(CopyDataFormat sourceFormat, List *formatOptions,
								   DataFileSchema * schema);
static bool MayHavePartitionDirectories(List *sourcePaths);
static List *OptionsWithoutFilename(List *formatOptions);
static char *JsonKeyPath(const char *key);
static void AppendJsonKeyProjection(StringInfo command, TupleDesc expectedDesc,
									DataFileSchema * scanNameSchema, bool preferVarchar,
									bool emitFilename);
static DuckDBTypeInfo ChooseCompatibleDuckDBType(Oid postgresTypeId, int postgresTypeMod,
												 CopyDataFormat sourceFormat,
												 bool preferVarchar);
static DuckDBTypeInfo GuessStorageType(DuckDBTypeInfo engineType,
									   CopyDataFormat sourceFormat);
static char *GetEmptyIcebergInputTypeName(Oid typeOid, int32 typmod);
static char *BuildColumnProjection(char *sourceName,
								   char *outputName,
								   DuckDBTypeInfo engineType,
								   CopyDataFormat sourceFormat,
								   List *formatOptions,
								   bool addAlias);
static bool TypeNeedsIcebergReadConversion(Oid typeOid);
static void AppendIcebergReadConversion(StringInfo buf, const char *expression,
										Oid typeOid, int32 typmod, int depth);
static char *BuildStorageToSurfaceProjection(const char *lookupName,
											 const char *sourceName,
											 const char *outputName,
											 Oid columnTypeId, int32 columnTypeMod,
											 DuckDBTypeInfo duckdbType,
											 DataFileSchema * storageSchema);
static char *GetLogFormatRegex(List *options);
static char *GetLogTimestampFormat(List *options);
static char *ApplyEqualityDeleteFilter(char *readFunctionCall,
									   DataFileSchema * schema,
									   List *equalityDeleteScans);

static DuckDBTypeInfo VARCHAR_TYPE =
{
	DUCKDB_TYPE_VARCHAR, false, "VARCHAR",
};


/*
 * ReadDataSourceQuery constructs a query to read from an external data
 * source.
 *
 * fileConstants, if not NULL, is read_parquet's file_constants argument: a
 * quoted string of the values columns, by field id, have in every row of a
 * Parquet file, by the file's path, which the scan takes instead of reading
 * the columns.
 */
char *
ReadDataSourceQuery(List *sourcePaths,
					List *positionDeletePaths,
					List *equalityDeleteScans,
					CopyDataFormat sourceFormat,
					CopyDataCompression sourceCompression,
					TupleDesc expectedDesc,
					List *formatOptions,
					DataFileSchema * schema,
					DataFileSchema * columnNameSchema,
					const char *fileConstants,
					ReadDataStats * stats,
					int flags)
{
	/* whether to prepare output for TRANSMIT */
	bool		isTransmit = (flags & READ_DATA_TRANSMIT) != 0;

	/* Scan names come from the source schema, output names from the target. */
	DataFileSchema *scanNameSchema = schema != NULL ? schema : columnNameSchema;
	DataFileSchema *outputNameSchema = columnNameSchema != NULL ? columnNameSchema : schema;

	ErrorOnNestedCaseCollision(schema);

	/* whether to read all types as varchar */
	bool		preferVarchar = (flags & READ_DATA_PREFER_VARCHAR) != 0;

	/*
	 * Determine whether to read filename and file_row_number and whether to
	 * include them in the query result (projection).
	 */
	ReadRowLocationMode readRowLocationMode = NO_ROW_LOCATION;

	if ((flags & READ_DATA_EMIT_ROW_LOCATION) != 0)
		readRowLocationMode = EMIT_ROW_LOCATION;
	else if ((flags & READ_DATA_READ_ROW_LOCATION) != 0)
		readRowLocationMode = READ_ROW_LOCATION;

	/* whether to emit _row_id from in read_parquet */
	bool		emitRowId = (flags & READ_DATA_EMIT_ROW_ID) != 0;

	/* whether to add explicit casts to the projection list */
	bool		addCast = (flags & READ_DATA_EXPLICIT_CAST) != 0;

	/* check whether we know the source row count */
	uint64		sourceRowCount = stats != NO_STATISTICS ? stats->sourceRowCount : 0;

	/*
	 * always read filename and file_row_number when there are position
	 * deletes.
	 */
	if (positionDeletePaths != NIL && readRowLocationMode == NO_ROW_LOCATION)
		readRowLocationMode = READ_ROW_LOCATION;

	StringInfoData command;

	initStringInfo(&command);

	if (isTransmit)
	{
		appendStringInfoString(&command, "TRANSMIT ");
	}

	appendStringInfoString(&command, "SELECT ");

	/* create an explicit projection if requested (incl. type casting) */
	if (expectedDesc != NULL)
	{
		char	   *projection = TupleDescToProjectionList(expectedDesc,
														   sourceFormat,
														   formatOptions,
														   readRowLocationMode,
														   emitRowId,
														   addCast,
														   schema,
														   scanNameSchema,
														   outputNameSchema);

		appendStringInfo(&command, "%s ", projection);
	}
	else
	{
		/* by default select all columns returned by the read function */
		appendStringInfoString(&command, "* ");

		/*
		 * When there are position delete files, we request filename and row
		 * number from read_parquet, but if the caller did not ask for them we
		 * should exclude them from the query result.
		 *
		 * When there is an expectedDesc, this is handled by not including
		 * them in the target list.
		 */
		if (readRowLocationMode == READ_ROW_LOCATION)
			appendStringInfoString(&command, "EXCLUDE(" INTERNAL_FILENAME_COLUMN_NAME ", file_row_number) ");
	}

	char	   *readFunctionCall = ReadDataSourceFunction(sourcePaths,
														  sourceRowCount,
														  sourceFormat,
														  sourceCompression,
														  expectedDesc,
														  formatOptions,
														  schema,
														  scanNameSchema,
														  fileConstants,
														  preferVarchar,
														  readRowLocationMode,
														  emitRowId);

	if (equalityDeleteScans != NIL)
		readFunctionCall = psprintf("(%s)",
									ApplyEqualityDeleteFilter(readFunctionCall, schema,
															  equalityDeleteScans));

	bool		scanReturnsFileColumns =
		ScanReturnsFileColumns(sourceFormat, formatOptions, schema);

	/*
	 * When the scan returns whichever columns are in the file, a dropped
	 * column puts the ones after it out of step.
	 */
	bool		matchByPosition = expectedDesc != NULL &&
		!(scanReturnsFileColumns && HasDroppedColumn(expectedDesc));

	/*
	 * The scan returns the filename column after the columns of the file and
	 * before any partition columns. We move it to the front, where the alias
	 * list can name it without knowing how many columns the file has.
	 */
	bool		filenameFirst = sourcePaths != NIL && matchByPosition &&
		GetBoolOption(formatOptions, "filename", false) &&
		HasFilenameColumn(expectedDesc);

	if (filenameFirst && readRowLocationMode != NO_ROW_LOCATION)
		/* the scan returns the file name only under the internal name */
		appendStringInfo(&command,
						 "FROM (SELECT " INTERNAL_FILENAME_COLUMN_NAME " AS _filename, * FROM %s)",
						 readFunctionCall);
	else if (filenameFirst)
	{
		appendStringInfo(&command,
						 "FROM (SELECT _filename, * EXCLUDE (_filename) FROM %s",
						 readFunctionCall);

		/*
		 * Partition columns are the last columns of the scan, so a table that
		 * has them but leaves out columns of the file does not match by
		 * position. A table function gives an error for the repeated name in
		 * that case, but a subquery does not. We add a scan with the same
		 * alias list for the error only, it is never executed.
		 */
		if (scanReturnsFileColumns && MayHavePartitionDirectories(sourcePaths))
		{
			char	   *checkFunctionCall =
				ReadDataSourceFunction(sourcePaths,
									   sourceRowCount,
									   sourceFormat,
									   sourceCompression,
									   expectedDesc,
									   OptionsWithoutFilename(formatOptions),
									   schema,
									   scanNameSchema,
									   fileConstants,
									   preferVarchar,
									   readRowLocationMode,
									   emitRowId);

			appendStringInfo(&command,
							 " WHERE NOT EXISTS (SELECT 1 FROM %s res %s WHERE false)",
							 checkFunctionCall,
							 TupleDescToAliasList(expectedDesc, outputNameSchema,
												  FILENAME_ALIAS_NONE));
		}

		appendStringInfoChar(&command, ')');
	}
	else if ((flags & READ_DATA_LEADING_COLUMNS) != 0 && matchByPosition &&
			 (schema != NULL || !MayHavePartitionDirectories(sourcePaths)))

		/*
		 * Columns after the ones in the alias list keep their own names. A
		 * table function does not allow those to repeat a name in the list,
		 * while a subquery does. We need the error when there can be
		 * partition columns, for the same reason as above.
		 */
		appendStringInfo(&command, "FROM (SELECT * FROM %s)", readFunctionCall);
	else
		appendStringInfo(&command, "FROM %s", readFunctionCall);

	if (expectedDesc != NULL)
	{
		/*
		 * The alias list is positional, so it uses the same names as the
		 * SELECT outputs.
		 */
		char	   *aliasList = TupleDescToAliasList(expectedDesc, outputNameSchema,
													 filenameFirst ? FILENAME_ALIAS_FIRST :
													 FILENAME_ALIAS_IN_ORDER);

		appendStringInfo(&command, " res %s", aliasList);
	}

	if (sourcePaths != NIL && positionDeletePaths != NIL)
	{
		/*
		 * Add an anti-join with the position delete files to filter out
		 * deleted rows. The anti-join is reasonably efficient in DuckDB.
		 *
		 * Engines built on Hadoop name the data files in their position
		 * deletes by s3a:// or s3n:// URLs, which reach this scan as s3://
		 * (see S3URLFromHadoopScheme), so the names are compared that way.
		 * The CASE repeats S3URLFromHadoopScheme in SQL, and [7:] relies on
		 * both schemes being 6 characters: keep the two in sync.
		 */

		appendStringInfo(&command,
						 " WHERE (" INTERNAL_FILENAME_COLUMN_NAME ", file_row_number)"
						 " NOT IN (SELECT (CASE WHEN starts_with(file_path, 's3a://')"
						 " OR starts_with(file_path, 's3n://')"
						 " THEN 's3://' || file_path[7:] ELSE file_path END, pos)"
						 " FROM read_parquet(%s",
						 PathListToString(positionDeletePaths));

		if (stats != NO_STATISTICS && stats->positionDeleteRowCount > 0)
		{
			/*
			 * We also add explicit_cardinality to the read_parquet call to
			 * ensure that the query planner has an accurate row count
			 * estimate.
			 */
			appendStringInfo(&command, ", explicit_cardinality=" UINT64_FORMAT, stats->positionDeleteRowCount);
		}

		appendStringInfoString(&command, "))");
	}

	return command.data;
}

/*
 * ApplyEqualityDeleteFilter wraps a read so rows whose stored equality key
 * matches a delete file are removed. The comparison uses the names that
 * read_parquet assigned, before the caller's alias list renames them.
 */
static char *
ApplyEqualityDeleteFilter(char *readFunctionCall, DataFileSchema * schema,
						  List *equalityDeleteScans)
{
	StringInfoData wrapped;
	bool		first = true;
	bool		dataCollision = DataFileSchemaHasCaseCollision(schema);

	initStringInfo(&wrapped);
	appendStringInfo(&wrapped, "SELECT * FROM %s AS d", readFunctionCall);

	foreach_ptr(ReadDataEqualityDeleteScan, deletion, equalityDeleteScans)
	{
		char	   *deleteQuery;
		bool		deleteCollision;

		/*
		 * Read the delete files as plain Parquet, with no position or
		 * equality deletes of their own.
		 */
		deleteQuery = ReadDataSourceQuery(deletion->paths,
										  NIL, NIL,
										  DATA_FORMAT_PARQUET,
										  DATA_COMPRESSION_INVALID,
										  NULL, NIL,
										  deletion->schema, NULL, NULL,
										  NO_STATISTICS, 0);
		deleteCollision = DataFileSchemaHasCaseCollision(deletion->schema);

		appendStringInfo(&wrapped,
						 "%s NOT EXISTS (SELECT 1 FROM (%s) AS e WHERE ",
						 first ? " WHERE" : " AND", deleteQuery);

		for (size_t i = 0; i < deletion->schema->nfields; i++)
		{
			DataFileSchemaField *field = &deletion->schema->fields[i];
			const char *dataName =
				duckdb_quote_identifier(DuckDBNameForFieldId(field->name,
															 field->id,
															 dataCollision));
			const char *deleteName =
				duckdb_quote_identifier(DuckDBNameForFieldId(field->name,
															 field->id,
															 deleteCollision));

			appendStringInfo(&wrapped, "%sd.%s IS NOT DISTINCT FROM e.%s",
							 i == 0 ? "" : " AND ", dataName, deleteName);
		}

		appendStringInfoChar(&wrapped, ')');
		first = false;
	}
	return wrapped.data;
}

static char *
JsonKeyPath(const char *key)
{
	StringInfoData path;
	const char *cursor = NULL;

	initStringInfo(&path);
	appendStringInfoString(&path, "$.\"");

	for (cursor = key; *cursor != '\0'; cursor++)
	{
		if (*cursor == '"' || *cursor == '\\')
			appendStringInfoChar(&path, '\\');

		appendStringInfoChar(&path, *cursor);
	}

	appendStringInfoChar(&path, '"');

	return path.data;
}


/* Pick JSON keys by exact name, since a DuckDB columns map ignores case. */
static void
AppendJsonKeyProjection(StringInfo command, TupleDesc expectedDesc,
						DataFileSchema * scanNameSchema, bool preferVarchar,
						bool emitFilename)
{
	bool		hasColumns = false;
	bool		hasCollision = DataFileSchemaHasCaseCollision(scanNameSchema);

	appendStringInfoString(command, "(SELECT ");

	for (int attnum = 1; attnum <= expectedDesc->natts; attnum++)
	{
		Form_pg_attribute column = TupleDescAttr(expectedDesc, attnum - 1);
		char	   *realName = NameStr(column->attname);

		if (column->attisdropped)
			continue;

		if (hasColumns)
			appendStringInfoString(command, ", ");

		hasColumns = true;

		if (emitFilename && strcmp(realName, "_filename") == 0)
		{
			appendStringInfoString(command, duckdb_quote_identifier(realName));
			continue;
		}

		DuckDBTypeInfo duckdbType = ChooseCompatibleDuckDBType(column->atttypid,
															   column->atttypmod,
															   DATA_FORMAT_JSON,
															   preferVarchar);
		DuckDBTypeInfo storageType = GuessStorageType(duckdbType, DATA_FORMAT_JSON);
		bool		isNested = duckdbType.isArrayType ||
			duckdbType.typeId == DUCKDB_TYPE_STRUCT ||
			duckdbType.typeId == DUCKDB_TYPE_MAP;

		appendStringInfo(command, "CAST(%s(json, %s) AS %s) AS %s",
						 isNested ? "json_extract" : "json_extract_string",
						 quote_literal_cstr(JsonKeyPath(realName)),
						 storageType.typeName,
						 duckdb_quote_identifier(DuckDBNameForColumn(scanNameSchema,
																	 realName,
																	 hasCollision)));
	}

	appendStringInfoString(command, " FROM read_json_objects(");
}


/*
 * ReadDataSourceFunction constructs a query to read_csv/parquet/json from an external data
 * source.
 */
static char *
ReadDataSourceFunction(List *sourcePaths,
					   uint64 sourceRowCount,
					   CopyDataFormat sourceFormat,
					   CopyDataCompression sourceCompression,
					   TupleDesc expectedDesc,
					   List *formatOptions,
					   DataFileSchema * schema,
					   DataFileSchema * scanNameSchema,
					   const char *fileConstants,
					   bool preferVarchar,
					   ReadRowLocationMode readRowLocationMode,
					   bool emitRowId)
{
	bool		emitFilename = GetBoolOption(formatOptions, "filename", false);

	if (list_length(sourcePaths) == 0)
	{
		return ReadEmptyDataSource(expectedDesc, sourceFormat, preferVarchar,
								   readRowLocationMode, scanNameSchema);
	}

	StringInfoData command;

	initStringInfo(&command);

	switch (sourceFormat)
	{
		case DATA_FORMAT_PARQUET:
		case DATA_FORMAT_ICEBERG:
			{
				appendStringInfo(&command, "read_parquet(%s",
								 PathListToString(sourcePaths));

				if (schema && schema->nfields > 0)
				{
					char	   *schemaOptions = BuildParquetSchema(schema, emitRowId);

					if (schemaOptions != NULL)
					{
						appendStringInfo(&command, ", %s", schemaOptions);
					}
				}

				if (sourceRowCount > 0)
					appendStringInfo(&command, ", explicit_cardinality=" UINT64_FORMAT, sourceRowCount);

				if (fileConstants != NULL)
					appendStringInfo(&command, ", file_constants=%s", fileConstants);

				if (readRowLocationMode != NO_ROW_LOCATION)
					appendStringInfoString(&command,
										   ", filename='" INTERNAL_FILENAME_COLUMN_NAME "', file_row_number=true");
				else if (emitFilename)
					appendStringInfoString(&command,
										   ", filename='_filename'");

				appendStringInfoString(&command, ")");

				break;
			}

		case DATA_FORMAT_DELTA:
			{
				if (list_length(sourcePaths) != 1)
				{
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									errmsg("multiple paths are not supported for Delta")));
				}

				appendStringInfo(&command, "delta_scan(%s",
								 PathListToString(sourcePaths));

				if (readRowLocationMode != NO_ROW_LOCATION || emitFilename)
					elog(ERROR, "querying delta tables with filename is currently unsupported");

				appendStringInfoString(&command, ")");

				break;
			}

		case DATA_FORMAT_JSON:
			{
				if (sourceCompression == DATA_COMPRESSION_SNAPPY)
				{
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									errmsg("pg_lake_copy: snappy compression is "
										   "not supported for JSON format")));
				}

				bool		pickKeysByName = expectedDesc != NULL && expectedDesc->natts > 0 &&
					DataFileSchemaHasCaseCollision(scanNameSchema);

				if (pickKeysByName)
					AppendJsonKeyProjection(&command, expectedDesc, scanNameSchema,
											preferVarchar, emitFilename);
				else
					appendStringInfoString(&command, "read_json_auto(");

				appendStringInfoString(&command, PathListToString(sourcePaths));

				/* read_json does not react well to compression='none' */
				if (sourceCompression != DATA_COMPRESSION_NONE)
				{
					const char *compressionName =
						CopyDataCompressionToName(sourceCompression);

					appendStringInfo(&command,
									 ", compression=%s",
									 quote_literal_cstr(compressionName));
				}

				if (!pickKeysByName && expectedDesc != NULL && expectedDesc->natts > 0)
				{
					/*
					 * if read_json_auto emits a filename, skip it in the
					 * columns map
					 *
					 * Partition columns can be in the map, since DuckDB takes
					 * their values from the path in any case.
					 */
					bool		skipFilename = emitFilename;
					bool		stopAtFilename = false;

					/*
					 * We prefer DuckDB to interpret all fields in JSON as
					 * text, such that cast failures (e.g. trying to write
					 * text into an int column) happen in PostgreSQL when
					 * parsing the intermediate CSV.
					 *
					 * We should revise this if we stop using CSV as an
					 * intermediate format.
					 */
					char	   *columnsMap = TupleDescToDuckDBColumnsMap(expectedDesc,
																		 sourceFormat,
																		 preferVarchar,
																		 skipFilename,
																		 stopAtFilename,
																		 NULL);

					appendStringInfo(&command, ", columns=%s", columnsMap);

				}

				if (emitFilename)
					appendStringInfoString(&command,
										   ", filename='_filename'");

				/* add other options as needed */
				DefElem    *maximumObjectSizeOption = GetOption(formatOptions, "maximum_object_size");

				if (maximumObjectSizeOption != NULL)
				{
					int64		maximumObjectSize = defGetInt64(maximumObjectSizeOption);

					if (maximumObjectSize < 0)
						ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
										errmsg("option value \"maximum_object_size\" must be non-negative")));

					appendStringInfo(&command,
									 ", maximum_object_size=" INT64_FORMAT,
									 maximumObjectSize);
				}

				appendStringInfoString(&command, pickKeysByName ? "))" : ")");
				break;
			}

		case DATA_FORMAT_CSV:
			{
				/*
				 * Defaults to false if auto_detect is not present in
				 * formatOptions
				 */
				bool		autoDetect = HasAutoDetect(formatOptions);

				if (sourceCompression == DATA_COMPRESSION_SNAPPY)
				{
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									errmsg("pg_lake_copy: snappy compression is "
										   "not supported for CSV format")));
				}

				appendStringInfo(&command,
								 "read_csv(%s",
								 PathListToString(sourcePaths));

				/* read_csv does not react well to compression='none' */
				if (sourceCompression != DATA_COMPRESSION_NONE)
				{
					const char *compressionName =
						CopyDataCompressionToName(sourceCompression);

					appendStringInfo(&command,
									 ", compression=%s",
									 quote_literal_cstr(compressionName));
				}

				/*
				 * Specify columns, which is required when auto_detect is
				 * false.
				 */
				if (expectedDesc != NULL && expectedDesc->natts > 0)
				{
					/*
					 * DuckDB 0.10.1+ skips automatic header detection if we
					 * specify both columns and auto_detect, so we omit
					 * columns when auto_detect is enabled.
					 */
					if (!autoDetect)
					{
						/*
						 * if read_csv emits a filename, skip it in the
						 * columns map
						 *
						 * The map has to match the columns in the file, so it
						 * cannot have the partition columns that may come
						 * after _filename.
						 */
						bool		skipFilename = emitFilename;
						bool		stopAtFilename = MayHavePartitionDirectories(sourcePaths);

						char	   *columnsMap = TupleDescToDuckDBColumnsMap(expectedDesc,
																			 sourceFormat,
																			 preferVarchar,
																			 skipFilename,
																			 stopAtFilename,
																			 scanNameSchema);

						appendStringInfo(&command, ", columns=%s", columnsMap);
					}
				}
				else
				{
					/*
					 * when there are 0 columns, we need to at specify
					 * auto-detect
					 */
					autoDetect = true;
				}

				/* propagate user-defined auto_detect value (false by default) */
				appendStringInfo(&command,
								 ", auto_detect=%s",
								 autoDetect ? "true" : "false");

				/*
				 * We normalize the list of options to include default values
				 * for all options, unless auto_detect is on, in which case we
				 * only include the explicitly defined ones.
				 */
				List	   *csvOptions = NormalizedExternalCSVOptions(formatOptions);

				appendStringInfoString(&command, CopyOptionsToReadCSVParams(csvOptions));

				if (emitFilename)
					appendStringInfoString(&command,
										   ", filename='_filename'");

				/* close read_csv( */
				appendStringInfo(&command, ")");
				break;
			}

		case DATA_FORMAT_GDAL:
			{
				if (list_length(sourcePaths) != 1)
				{
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									errmsg("multiple paths are not supported for GDAL")));
				}

				char	   *path = (char *) linitial(sourcePaths);

				/*
				 * Force keep_wkb so geometry stays as raw WKB BLOB. This
				 * avoids DuckDB's strict Arrow-to-GEOMETRY conversion that
				 * throws on types like MULTICURVE.
				 */
				char	   *stReadCall =
					GDALReadFunctionCall(path, sourceCompression, formatOptions, true);

				appendStringInfoString(&command, stReadCall);
				break;
			}

		case DATA_FORMAT_LOG:
			{
				char	   *regex = GetLogFormatRegex(formatOptions);

				if (sourceCompression == DATA_COMPRESSION_SNAPPY)
				{
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									errmsg("pg_lake_copy: snappy compression is "
										   "not supported for log format")));
				}

				/* open log_struct expand query  */
				appendStringInfoString(&command,
									   "(SELECT log_struct.*");

				if (emitFilename)
					appendStringInfoString(&command,
										   ", _filename");

				/*
				 * When we have the filename option, we skip it in
				 * TupleDescToDuckDBColumnsArray since it does not appear in
				 * the log file.
				 */
				bool		skipFilename = emitFilename;

				/* open regex query */
				appendStringInfo(&command,
								 " FROM (SELECT regexp_extract(log_line, %s, %s) AS log_struct",
								 quote_literal_cstr(regex),
								 TupleDescToDuckDBColumnsArray(expectedDesc, skipFilename));

				if (emitFilename)
					appendStringInfoString(&command,
										   ", _filename");

				/* open read_csv( */
				appendStringInfo(&command,
								 " FROM read_csv(%s, header=False",
								 PathListToString(sourcePaths));

				const char *compressionName =
					CopyDataCompressionToName(sourceCompression);

				appendStringInfo(&command,
								 ", compression=%s",
								 quote_literal_cstr(compressionName));

				appendStringInfo(&command, ", columns={'log_line':'TEXT'}");
				appendStringInfo(&command, ", delim=E'\\n'");

				if (emitFilename)
					appendStringInfoString(&command,
										   ", filename='_filename'");
				/* close read_csv( */
				appendStringInfo(&command, ")");

				/* close regex query */
				appendStringInfo(&command, ")");

				/* close log_struct expand query */
				appendStringInfo(&command, ")");
				break;
			}



		default:
			elog(ERROR, "unexpected format: %s", CopyDataFormatToName(sourceFormat));
	}

	return command.data;
}


/*
* BuildParquetSchema builds a parquet schema from a schema
* field. The return value is passed to
* read_parquet(.. schema=...) to read the parquet file.
* This option is an undocumented feature of the read_parquet()
* function, but it is necessary to read parquet files with
* different schemas.
*
* This is especially important for supporting schema
* evolution for iceberg tables. Different parquet files
* may have different schemas, and we need to be able to
* read them all. The
*/
static char *
BuildParquetSchema(DataFileSchema * schema, bool emitRowId)
{
	StringInfoData schemaString;

	initStringInfo(&schemaString);

	appendStringInfoString(&schemaString, "schema=map {");

	bool		addComma = false;
	bool		hasCollision = DataFileSchemaHasCaseCollision(schema);
	bool		hasMappedNames = false;
	bool		hasNestedFields = false;

	for (size_t fieldIdx = 0; fieldIdx < schema->nfields; fieldIdx++)
	{
		if (schema->fields[fieldIdx].mappedNames != NIL)
			hasMappedNames = true;
		if (schema->fields[fieldIdx].type->type != FIELD_TYPE_SCALAR)
			hasNestedFields = true;
	}

	for (size_t fieldIdx = 0; fieldIdx < schema->nfields; fieldIdx++)
	{
		DataFileSchemaField *field = &schema->fields[fieldIdx];

		if (addComma)
			appendStringInfoString(&schemaString, ", ");

		const char *defaultValue = "NULL";

		if (field->initialDefault != NULL)
		{
			defaultValue = quote_literal_cstr(field->duckSerializedInitialDefault);
		}

		/*
		 * add this to the schema 0: {name: 'renamed_i', type: 'BIGINT',
		 * default_value: '<default>'}
		 */
		appendStringInfo(&schemaString, "%d: {name: %s, type: %s, default_value: %s",
						 field->id,
						 quote_literal_cstr(DuckDBNameForFieldId(field->name, field->id,
																 hasCollision)),
						 quote_literal_cstr(GetSchemaType(field->type)),
						 defaultValue);

		/* every map value needs the same struct type */
		if (hasMappedNames)
			appendStringInfo(&schemaString, ", names: %s",
							 MappedNamesToDuckDBList(field->mappedNames));
		if (hasNestedFields)
			appendStringInfo(&schemaString, ", nested: %s",
							 NestedFieldsToDuckDBList(field->type, field->id));

		appendStringInfoString(&schemaString, "}");

		addComma = true;
	}

	if (emitRowId)
		appendStringInfo(&schemaString, "%s %d: {name: '_row_id', type: 'BIGINT', default_value: NULL%s%s}",
						 addComma ? ", " : "",
						 ICEBERG_ROWID_FIELD_ID,
						 hasMappedNames ? ", names: NULL::VARCHAR[]" : "",
						 hasNestedFields ? ", nested: NULL::" NESTED_FIELDS_TYPE : "");

	appendStringInfoString(&schemaString, "}");

	return schemaString.data;
}


/*
 * NestedFieldsToDuckDBList returns a DuckDB literal of the fields nested in a
 * column of the given type and field id, by which read_parquet matches the
 * nested fields of each file by field id, or a NULL one for a scalar column.
 */
static char *
NestedFieldsToDuckDBList(Field * field, int fieldId)
{
	if (field->type == FIELD_TYPE_SCALAR)
		return "NULL::" NESTED_FIELDS_TYPE;

	StringInfoData list;

	initStringInfo(&list);
	appendStringInfoChar(&list, '[');
	AppendNestedFields(&list, field, fieldId);
	appendStringInfoString(&list, "]::" NESTED_FIELDS_TYPE);

	return list.data;
}


/*
 * AppendNestedFields appends the fields nested in a field of the given type and
 * field id: a struct field under its name, with the names the name mapping
 * gives it in files without field ids, a list element as "element", and a map
 * key and value as "key" and "value".
 */
static void
AppendNestedFields(StringInfo list, Field * field, int parentId)
{
	switch (field->type)
	{
		case FIELD_TYPE_SCALAR:
			break;

		case FIELD_TYPE_LIST:
			AppendNestedField(list, parentId, field->field.list.elementId, "element", NIL);
			AppendNestedFields(list, field->field.list.element, field->field.list.elementId);
			break;

		case FIELD_TYPE_MAP:
			AppendNestedField(list, parentId, field->field.map.keyId, "key", NIL);
			AppendNestedFields(list, field->field.map.key, field->field.map.keyId);
			AppendNestedField(list, parentId, field->field.map.valueId, "value", NIL);
			AppendNestedFields(list, field->field.map.value, field->field.map.valueId);
			break;

		case FIELD_TYPE_STRUCT:
			for (size_t fieldIdx = 0; fieldIdx < field->field.structType.nfields; fieldIdx++)
			{
				FieldStructElement *element = &field->field.structType.fields[fieldIdx];

				AppendNestedField(list, parentId, element->id, element->name,
								  element->mappedNames);
				AppendNestedFields(list, element->type, element->id);
			}
			break;
	}
}


static void
AppendNestedField(StringInfo list, int parentId, int fieldId, const char *name, List *names)
{
	if (list->data[list->len - 1] != '[')
		appendStringInfoString(list, ", ");

	appendStringInfo(list, "{parent_id: %d, field_id: %d, name: %s, names: %s}",
					 parentId, fieldId, quote_literal_cstr(name), MappedNamesToDuckDBList(names));
}


/*
 * MappedNamesToDuckDBList returns a DuckDB VARCHAR[] literal of the given
 * names, or a NULL one.
 */
static char *
MappedNamesToDuckDBList(List *names)
{
	if (names == NIL)
		return "NULL::VARCHAR[]";

	StringInfoData list;

	initStringInfo(&list);
	appendStringInfoChar(&list, '[');

	ListCell   *nameCell = NULL;

	foreach(nameCell, names)
	{
		if (foreach_current_index(nameCell) > 0)
			appendStringInfoString(&list, ", ");

		appendStringInfoString(&list, quote_literal_cstr(lfirst(nameCell)));
	}

	appendStringInfoString(&list, "]::VARCHAR[]");

	return list.data;
}


/*
* GetSchemaType returns the schema type for a given field.
*/
static char *
GetSchemaType(Field * field)
{
	StringInfoData str;

	initStringInfo(&str);

	switch (field->type)
	{
		case FIELD_TYPE_SCALAR:
			{
				const char *typeName =
					IcebergScalarTypeNameToDuckDBTypeName(field->field.scalar.typeName);

				appendStringInfoString(&str, typeName);
				break;
			}

		case FIELD_TYPE_LIST:
			{
				/* Recursively get the element type and append '[]' */
				char	   *elemType = GetSchemaType(field->field.list.element);

				appendStringInfo(&str, "%s[]", elemType);
				break;
			}

		case FIELD_TYPE_MAP:
			{
				/* Recursively get the key and value types */
				char	   *keyType = GetSchemaType(field->field.map.key);
				char	   *valueType = GetSchemaType(field->field.map.value);

				appendStringInfo(&str, "MAP(%s,%s)", keyType, valueType);
				break;
			}

		case FIELD_TYPE_STRUCT:
			{
				appendStringInfoString(&str, "STRUCT(");
				bool		first = true;

				/* Iterate over the list of fields in the struct */
				size_t		totalFields = field->field.structType.nfields;

				for (size_t fieldIdx = 0; fieldIdx < totalFields; fieldIdx++)
				{
					FieldStructElement *structElementField = &field->field.structType.fields[fieldIdx];

					if (!first)
						appendStringInfoString(&str, ", ");
					else
						first = false;

					/* Recursively get the field type */
					char	   *fieldType = GetSchemaType(structElementField->type);

					appendStringInfo(&str, "%s %s", duckdb_quote_identifier(structElementField->name), fieldType);
				}
				appendStringInfoChar(&str, ')');
				break;
			}

		default:
			/* Handle unknown kinds */
			ereport(ERROR, (errmsg("Unknown FieldType: %d", field->type)));
	}

	/* Return the constructed type string */
	return str.data;
}


/*
 * IcebergScalarTypeNameToDuckDBTypeName maps an Iceberg scalar type name to the
 * DuckDB type name used in the read_parquet() schema option.
 *
 * The Iceberg names we store double as DuckDB type names, so they are passed
 * through as-is. The exception is fixed[L], which DuckDB parses as an array of
 * L "fixed" values instead of a fixed-length binary.
 */
static const char *
IcebergScalarTypeNameToDuckDBTypeName(const char *icebergTypeName)
{
	if (strncmp(icebergTypeName, "fixed", strlen("fixed")) == 0)
		return "BLOB";

	return icebergTypeName;
}


/*
 * GetEmptyIcebergInputTypeName returns the DuckDB type that an empty Iceberg
 * input must expose to the target-derived read projection.
 *
 * Start with the same compatible-type and storage-type inference used by the
 * existing empty-source path. This preserves its DuckDB capability clamps and
 * fallbacks, as well as unrelated storage rewrites such as geometry -> BLOB.
 * Only recurse into a type subtree when the Iceberg read conversion needs its
 * structure in order to reach an INTERVAL or TIMETZ leaf.
 *
 * The type must be derived from the target descriptor, not the source schema:
 * external Iceberg COPY aliases source columns to target names positionally,
 * so the source field names and shapes need not describe the projection.
 */
static char *
GetEmptyIcebergInputTypeName(Oid typeOid, int32 typmod)
{
	bool		needsConversion = TypeNeedsIcebergReadConversion(typeOid);

	if (!needsConversion || typeOid == INTERVALOID || typeOid == TIMETZOID)
	{
		DuckDBTypeInfo duckdbType = ChooseCompatibleDuckDBType(typeOid, typmod,
															   DATA_FORMAT_ICEBERG,
															   false);
		DuckDBTypeInfo storageType = GuessStorageType(duckdbType,
													  DATA_FORMAT_ICEBERG);

		return storageType.typeName;
	}

	Oid			elementType = get_element_type(typeOid);

	if (OidIsValid(elementType))
		return psprintf("%s[]",
						GetEmptyIcebergInputTypeName(elementType, typmod));

	/*
	 * Maps are domains over arrays, so recognize them before the generic
	 * domain branch to preserve their DuckDB MAP shape.
	 */
	if (IsMapTypeOid(typeOid))
	{
		PGType		keyType = GetMapKeyType(typeOid);
		PGType		valueType = GetMapValueType(typeOid);

		return psprintf("MAP(%s,%s)",
						GetEmptyIcebergInputTypeName(keyType.postgresTypeOid,
													 keyType.postgresTypeMod),
						GetEmptyIcebergInputTypeName(valueType.postgresTypeOid,
													 valueType.postgresTypeMod));
	}

	char		typeKind = get_typtype(typeOid);

	if (typeKind == TYPTYPE_DOMAIN)
	{
		Oid			baseType = getBaseTypeAndTypmod(typeOid, &typmod);

		return GetEmptyIcebergInputTypeName(baseType, typmod);
	}

	if (typeKind == TYPTYPE_COMPOSITE)
	{
		TupleDesc	tupleDesc = lookup_rowtype_tupdesc(typeOid, -1);
		StringInfoData typeName;
		bool		firstField = true;

		initStringInfo(&typeName);
		appendStringInfoString(&typeName, "STRUCT(");

		for (int attributeIndex = 0;
			 attributeIndex < tupleDesc->natts;
			 attributeIndex++)
		{
			Form_pg_attribute attribute =
				TupleDescAttr(tupleDesc, attributeIndex);

			if (attribute->attisdropped)
				continue;

			if (!firstField)
				appendStringInfoString(&typeName, ", ");

			appendStringInfo(&typeName, "%s %s",
							 duckdb_quote_identifier(NameStr(attribute->attname)),
							 GetEmptyIcebergInputTypeName(attribute->atttypid,
														  attribute->atttypmod));
			firstField = false;
		}

		appendStringInfoChar(&typeName, ')');
		ReleaseTupleDesc(tupleDesc);
		return typeName.data;
	}

	/*
	 * TypeNeedsIcebergReadConversion and this renderer walk the same type
	 * families, so a conversion-requiring type must have returned above.
	 */
	elog(ERROR, "unexpected type for empty Iceberg input: %u", typeOid);
}



/*
 * ReadEmptyDataSource generates a query that returns 0 results, but with
 * the types specified in tupleDesc.
 */
static char *
ReadEmptyDataSource(TupleDesc tupleDesc, CopyDataFormat sourceFormat, bool preferVarchar,
					ReadRowLocationMode readRowLocationMode, DataFileSchema * scanNameSchema)
{
	StringInfoData query;

	initStringInfo(&query);
	appendStringInfoString(&query, "(SELECT ");

	bool		addComma = false;
	bool		hasCollision = DataFileSchemaHasCaseCollision(scanNameSchema);

	for (int attnum = 1; attnum <= tupleDesc->natts; attnum++)
	{
		Form_pg_attribute column = TupleDescAttr(tupleDesc, attnum - 1);

		if (column->attisdropped)
		{
			continue;
		}

		char	   *realName = NameStr(column->attname);
		char	   *columnName = DuckDBNameForColumn(scanNameSchema, realName, hasCollision);
		Oid			columnTypeId = column->atttypid;
		int			columnTypeMod = column->atttypmod;

		char	   *inputTypeName;

		if (sourceFormat == DATA_FORMAT_ICEBERG)
		{
			/*
			 * Iceberg's read projection always performs native leaf
			 * conversions, so its empty input must expose the structure those
			 * conversions expect.
			 */
			inputTypeName =
				GetEmptyIcebergInputTypeName(columnTypeId, columnTypeMod);
		}
		else
		{
			DuckDBTypeInfo duckdbTypeInfo =
				ChooseCompatibleDuckDBType(columnTypeId, columnTypeMod,
										   sourceFormat, preferVarchar);
			DuckDBTypeInfo storageType =
				GuessStorageType(duckdbTypeInfo, sourceFormat);

			inputTypeName = storageType.typeName;
		}

		appendStringInfo(&query, "%s NULL::%s AS %s",
						 addComma ? "," : "",
						 inputTypeName,
						 duckdb_quote_identifier(columnName));

		addComma = true;
	}

	if (readRowLocationMode != NO_ROW_LOCATION)
		appendStringInfo(&query,
						 ", NULL::bigint AS file_row_number, NULL::text AS " INTERNAL_FILENAME_COLUMN_NAME);

	appendStringInfoString(&query, " WHERE false)");

	return query.data;
}


/*
 * TupleDescToColumnMap converts a PostgreSQL tuple descriptor to
 * a DuckDB columns map in string form.
 *
 * With skipFilename, the _filename column is left out. With stopAtFilename,
 * the columns after it are left out as well.
 */
char *
TupleDescToDuckDBColumnsMap(TupleDesc tupleDesc, CopyDataFormat sourceFormat, bool preferVarchar,
							bool skipFilename, bool stopAtFilename,
							DataFileSchema * nameSchema)
{
	StringInfoData map;

	initStringInfo(&map);

	bool		addComma = false;
	bool		hasCollision = DataFileSchemaHasCaseCollision(nameSchema);

	appendStringInfoString(&map, "{");

	for (int attnum = 1; attnum <= tupleDesc->natts; attnum++)
	{
		Form_pg_attribute column = TupleDescAttr(tupleDesc, attnum - 1);

		if (column->attisdropped)
		{
			continue;
		}

		char	   *realName = NameStr(column->attname);

		if (skipFilename && strcmp(realName, "_filename") == 0)
		{
			if (!stopAtFilename)
				continue;

			/*
			 * We exit the loop because the only columns we expect after
			 * _filename are hive partitioning columns and those should not
			 * appears in the columns map which is meant for parsing.
			 */
			break;
		}

		char	   *columnName = DuckDBNameForColumn(nameSchema, realName, hasCollision);

		Oid			columnTypeId = column->atttypid;
		int			columnTypeMod = column->atttypmod;
		DuckDBTypeInfo duckdbType = ChooseCompatibleDuckDBType(columnTypeId,
															   columnTypeMod,
															   sourceFormat,
															   preferVarchar);
		DuckDBTypeInfo storageType = GuessStorageType(duckdbType, sourceFormat);

		char	   *readTypeName = duckdbType.typeName;

		if (storageType.typeId != duckdbType.typeId)
		{
			/*
			 * read using the storage type name, we'll cast it in the
			 * projection
			 */
			readTypeName = storageType.typeName;
		}

		/* use the storage type name to read CSV/JSON */
		appendStringInfo(&map, "%s%s:%s",
						 addComma ? "," : "",
						 quote_literal_cstr(columnName),
						 quote_literal_cstr(readTypeName));

		addComma = true;
	}

	appendStringInfoString(&map, "}");

	return map.data;
}


/*
 * TupleDescToDuckDBColumnsArray converts a PostgreSQL tuple descriptor to
 * a DuckDB column names array.
 */
static char *
TupleDescToDuckDBColumnsArray(TupleDesc tupleDesc, bool skipFilename)
{
	StringInfoData array;

	initStringInfo(&array);

	bool		addComma = false;

	appendStringInfoString(&array, "[");

	for (int attnum = 1; attnum <= tupleDesc->natts; attnum++)
	{
		Form_pg_attribute column = TupleDescAttr(tupleDesc, attnum - 1);

		if (column->attisdropped)
			continue;

		char	   *columnName = NameStr(column->attname);

		if (skipFilename && strcmp(columnName, "_filename") == 0)
			continue;

		appendStringInfo(&array, "%s%s",
						 addComma ? "," : "",
						 quote_literal_cstr(columnName));

		addComma = true;
	}

	appendStringInfoString(&array, "]");

	return array.data;
}


/*
 * TupleDescToAliasList converts a PostgreSQL tuple descriptor to
 * an alias list in string form.
 *
 * The columns are in the order of the tuple descriptor, except for _filename,
 * which goes where filenameAlias says.
 */
static char *
TupleDescToAliasList(TupleDesc tupleDesc, DataFileSchema * nameSchema,
					 FilenameAlias filenameAlias)
{
	StringInfoData alias;

	initStringInfo(&alias);

	bool		hasColumns = false;
	bool		hasCollision = DataFileSchemaHasCaseCollision(nameSchema);

	if (filenameAlias == FILENAME_ALIAS_FIRST)
	{
		appendStringInfo(&alias, "(%s",
						 duckdb_quote_identifier(DuckDBNameForColumn(nameSchema,
																	 "_filename",
																	 hasCollision)));
		hasColumns = true;
	}

	for (int attnum = 1; attnum <= tupleDesc->natts; attnum++)
	{
		Form_pg_attribute column = TupleDescAttr(tupleDesc, attnum - 1);

		if (column->attisdropped)
			continue;

		if (filenameAlias != FILENAME_ALIAS_IN_ORDER &&
			strcmp(NameStr(column->attname), "_filename") == 0)
			continue;

		char	   *columnName = DuckDBNameForColumn(nameSchema,
													 NameStr(column->attname),
													 hasCollision);

		appendStringInfo(&alias, "%s%s",
						 hasColumns ? "," : "(",
						 duckdb_quote_identifier(columnName));

		hasColumns = true;
	}

	if (hasColumns)
		appendStringInfoString(&alias, ")");

	return alias.data;
}


/*
 * HasFilenameColumn returns whether the tuple descriptor has a _filename
 * column.
 */
static bool
HasFilenameColumn(TupleDesc tupleDesc)
{
	for (int attnum = 1; attnum <= tupleDesc->natts; attnum++)
	{
		Form_pg_attribute column = TupleDescAttr(tupleDesc, attnum - 1);

		if (!column->attisdropped && strcmp(NameStr(column->attname), "_filename") == 0)
			return true;
	}

	return false;
}


/*
 * HasDroppedColumn returns whether the tuple descriptor has a dropped column.
 */
static bool
HasDroppedColumn(TupleDesc tupleDesc)
{
	for (int attnum = 1; attnum <= tupleDesc->natts; attnum++)
	{
		if (TupleDescAttr(tupleDesc, attnum - 1)->attisdropped)
			return true;
	}

	return false;
}


/*
 * ScanReturnsFileColumns returns whether the read function returns whichever
 * columns are in the file, rather than the ones we pass to it.
 */
static bool
ScanReturnsFileColumns(CopyDataFormat sourceFormat, List *formatOptions,
					   DataFileSchema * schema)
{
	if (schema != NULL)
		return false;

	return sourceFormat == DATA_FORMAT_PARQUET ||
		sourceFormat == DATA_FORMAT_DELTA ||
		sourceFormat == DATA_FORMAT_GDAL ||
		(sourceFormat == DATA_FORMAT_CSV && HasAutoDetect(formatOptions));
}


/*
 * OptionsWithoutFilename returns the options other than filename.
 */
static List *
OptionsWithoutFilename(List *formatOptions)
{
	List	   *otherOptions = NIL;

	foreach_node(DefElem, option, formatOptions)
	{
		if (strcmp(option->defname, "filename") != 0)
			otherOptions = lappend(otherOptions, option);
	}

	return otherOptions;
}


/*
 * MayHavePartitionDirectories returns whether the paths can have Hive-style
 * partition directories (key=value), for which DuckDB adds columns to the
 * scan. We do not know which directories a wildcard matches, so any wildcard
 * in a directory name counts.
 */
static bool
MayHavePartitionDirectories(List *sourcePaths)
{
	foreach_ptr(char, sourcePath, sourcePaths)
	{
		char	   *path = StripFromChar(sourcePath, '?');
		char	   *fileName = strrchr(path, '/');

		if (fileName != NULL && strcspn(path, "=*[") < (size_t) (fileName - path))
			return true;
	}

	return false;
}


/*
 * TypeNeedsIcebergReadConversion recursively checks whether a PostgreSQL type
 * contains a value whose Iceberg representation must be converted before it
 * is sent back to PostgreSQL. Iceberg stores INTERVAL as a struct and TIMETZ
 * as a UTC-normalized TIME, so both need an explicit read-side conversion.
 */
static bool
TypeNeedsIcebergReadConversion(Oid typeOid)
{
	if (typeOid == INTERVALOID || typeOid == TIMETZOID)
		return true;

	Oid			elementType = get_element_type(typeOid);

	if (OidIsValid(elementType))
		return TypeNeedsIcebergReadConversion(elementType);

	/*
	 * Maps are domains over arrays. The get_element_type() check above does
	 * not swallow them (it only recognizes true arrays and returns InvalidOid
	 * for domains over arrays), but the generic domain unwrap below would, so
	 * maps must be recognized here first.
	 */
	if (IsMapTypeOid(typeOid))
	{
		PGType		keyType = GetMapKeyType(typeOid);
		PGType		valueType = GetMapValueType(typeOid);

		return TypeNeedsIcebergReadConversion(keyType.postgresTypeOid) ||
			TypeNeedsIcebergReadConversion(valueType.postgresTypeOid);
	}

	char		typeKind = get_typtype(typeOid);

	if (typeKind == TYPTYPE_DOMAIN)
		return TypeNeedsIcebergReadConversion(getBaseType(typeOid));

	if (typeKind == TYPTYPE_COMPOSITE)
	{
		TupleDesc	tupleDesc = lookup_rowtype_tupdesc(typeOid, -1);
		bool		needsConversion = false;

		for (int attributeIndex = 0;
			 attributeIndex < tupleDesc->natts;
			 attributeIndex++)
		{
			Form_pg_attribute attribute =
				TupleDescAttr(tupleDesc, attributeIndex);

			if (attribute->attisdropped)
				continue;

			if (TypeNeedsIcebergReadConversion(attribute->atttypid))
			{
				needsConversion = true;
				break;
			}
		}

		ReleaseTupleDesc(tupleDesc);
		return needsConversion;
	}

	return false;
}


/*
 * AppendIcebergReadConversion emits the read-side inverse of the native-type
 * Iceberg write conversion for one expression. It recursively rebuilds only
 * containers with an INTERVAL or TIMETZ descendant. The caller must first
 * establish that typeOid needs conversion with
 * TypeNeedsIcebergReadConversion.
 *
 * The traversal deliberately mirrors AppendRewriteExpression's
 * ICEBERG_REWRITE_NATIVE_ENCODE family in iceberg_query_validation.c (branch
 * order, lambda variable naming, NULL handling), with
 * TypeNeedsIcebergReadConversion twinning TypeNeedsNativeConversion as the
 * gate. A new native type must be added to all four.
 */
static void
AppendIcebergReadConversion(StringInfo buf, const char *expression,
							Oid typeOid, int32 typmod, int depth)
{
	if (typeOid == INTERVALOID)
	{
		appendStringInfo(buf,
						 "(to_months((%s).months) + "
						 "to_days((%s).days) + "
						 "to_microseconds((%s).microseconds))",
						 expression, expression, expression);
		return;
	}

	if (typeOid == TIMETZOID)
	{
		/*
		 * Iceberg has no time-with-time-zone type. The stored TIME digits are
		 * already UTC-normalized; casting in DuckDB attaches +00 before the
		 * value reaches PostgreSQL, avoiding session-timezone
		 * reinterpretation by timetz_in.
		 */
		appendStringInfo(buf, "CAST((%s) AS TIMETZ)", expression);
		return;
	}

	Oid			elementType = get_element_type(typeOid);

	if (OidIsValid(elementType))
	{
		char	   *lambdaVariable = psprintf("_x%d", depth);

		appendStringInfo(buf, "list_transform(%s, %s -> ",
						 expression, lambdaVariable);

		/*
		 * An array's typmod applies to its element type. The recursion must
		 * produce an expression here: TypeNeedsIcebergReadConversion approved
		 * the element type above, and the two functions walk types
		 * identically.
		 */
		AppendIcebergReadConversion(buf, lambdaVariable, elementType, typmod,
									depth + 1);
		appendStringInfoChar(buf, ')');
		return;
	}

	/*
	 * pg_map represents a map as a domain over an array of key/value
	 * composites. The array branch above does not capture it
	 * (get_element_type only recognizes true arrays, not domains over
	 * arrays), but the generic domain unwrap below would, and rebuilding the
	 * base array with list_transform would lose DuckDB's MAP shape.
	 */
	if (IsMapTypeOid(typeOid))
	{
		PGType		keyType = GetMapKeyType(typeOid);
		PGType		valueType = GetMapValueType(typeOid);
		bool		convertKey =
			TypeNeedsIcebergReadConversion(keyType.postgresTypeOid);
		bool		convertValue =
			TypeNeedsIcebergReadConversion(valueType.postgresTypeOid);

		char	   *lambdaVariable = psprintf("_x%d", depth);
		char	   *keyExpression = psprintf("%s.key", lambdaVariable);
		char	   *valueExpression = psprintf("%s.value", lambdaVariable);

		appendStringInfo(buf,
						 "map_from_entries(list_transform(map_entries(%s), "
						 "%s -> struct_pack(key := ",
						 expression, lambdaVariable);

		/*
		 * Same invariant as the array branch: TypeNeedsIcebergReadConversion
		 * approved whichever side we recurse into, so the recursion must
		 * produce an expression.
		 */
		if (convertKey)
		{
			AppendIcebergReadConversion(buf, keyExpression,
										keyType.postgresTypeOid,
										keyType.postgresTypeMod,
										depth + 1);
		}
		else
			appendStringInfoString(buf, keyExpression);

		appendStringInfoString(buf, ", value := ");

		if (convertValue)
		{
			AppendIcebergReadConversion(buf, valueExpression,
										valueType.postgresTypeOid,
										valueType.postgresTypeMod,
										depth + 1);
		}
		else
			appendStringInfoString(buf, valueExpression);

		appendStringInfoString(buf, ")))");
		return;
	}

	char		typeKind = get_typtype(typeOid);

	if (typeKind == TYPTYPE_DOMAIN)
	{
		Oid			baseType = getBaseTypeAndTypmod(typeOid, &typmod);

		AppendIcebergReadConversion(buf, expression, baseType, typmod, depth);
		return;
	}

	if (typeKind == TYPTYPE_COMPOSITE)
	{
		TupleDesc	tupleDesc = lookup_rowtype_tupdesc(typeOid, -1);
		bool		firstField = true;

		/*
		 * struct_pack builds a fresh struct with reset validity, so without
		 * the CASE guard a NULL composite would come back as a non-NULL
		 * struct of NULL fields (DuckDB's IS NOT NULL on structs is
		 * value-level, not the SQL per-field row rule). See the matching
		 * rebuild in AppendRewriteExpression for the full story.
		 */
		appendStringInfo(buf, "CASE WHEN %s IS NOT NULL THEN struct_pack(",
						 expression);

		for (int attributeIndex = 0;
			 attributeIndex < tupleDesc->natts;
			 attributeIndex++)
		{
			Form_pg_attribute attribute =
				TupleDescAttr(tupleDesc, attributeIndex);

			if (attribute->attisdropped)
				continue;

			if (!firstField)
				appendStringInfoString(buf, ", ");

			const char *fieldName = NameStr(attribute->attname);
			const char *quotedFieldName =
				duckdb_quote_identifier(fieldName);
			char	   *fieldExpression =
				psprintf("%s.%s", expression, quotedFieldName);

			appendStringInfo(buf, "%s := ", quotedFieldName);

			if (TypeNeedsIcebergReadConversion(attribute->atttypid))
				AppendIcebergReadConversion(buf, fieldExpression,
											attribute->atttypid,
											attribute->atttypmod,
											depth);
			else
				appendStringInfoString(buf, fieldExpression);

			firstField = false;
		}

		appendStringInfoString(buf, ") ELSE NULL END");
		ReleaseTupleDesc(tupleDesc);
		return;
	}

	elog(ERROR, "unexpected type for Iceberg read conversion: %u", typeOid);
}


/*
 * BuildIcebergReadConversion returns a DuckDB expression that converts all
 * native-type leaves in expression from their Iceberg representation to their
 * PostgreSQL/DuckDB surface type, or NULL when no conversion is required.
 *
 * Declared in read_data.h so a caller building its own query over
 * Iceberg-format data can apply the same conversion the read path applies.
 */
char *
BuildIcebergReadConversion(const char *expression, Oid typeOid, int32 typmod)
{
	StringInfoData conversion;

	if (!TypeNeedsIcebergReadConversion(typeOid))
		return NULL;

	initStringInfo(&conversion);
	AppendIcebergReadConversion(&conversion, expression, typeOid, typmod, 0);
	return conversion.data;
}


/*
 * BuildStorageToSurfaceProjection is the read-side inverse of the write-side
 * IcebergWrapQueryWithRewrites: where the write path casts a surface leaf down
 * to its persisted storage type (e.g. a nested uuid -> iceberg string under
 * compatibility_mode), this brings the leaf back up to the surface type on
 * read.  The read schema makes DuckDB return the leaf in its storage form, but
 * PostgreSQL expects the surface type, so a recursive CAST to the surface duck
 * type lifts every diverging leaf back.
 *
 * Returns the full "CAST(...) AS column" projection for a storage-diverging
 * column, or NULL when the column has no divergence (the caller then emits the
 * column through its normal projection).
 */
static char *
BuildStorageToSurfaceProjection(const char *lookupName, const char *sourceName,
								const char *outputName, Oid columnTypeId,
								int32 columnTypeMod, DuckDBTypeInfo duckdbType,
								DataFileSchema * storageSchema)
{
	Field	   *storageField = StorageFieldForColumn(storageSchema, lookupName);

	if (!TypeHasStorageDivergentLeaf(columnTypeId, columnTypeMod, storageField))
		return NULL;

	const char *reconstruction = NULL;
	const char *castTargetType = duckdbType.typeName;

	/*
	 * Native-type fields living alongside a diverging leaf are reconstructed
	 * before the whole value is cast back to its surface type. A struct
	 * cannot cast an Iceberg interval struct directly to INTERVAL, and
	 * casting its UTC-normalized TIME fields straight to the PostgreSQL
	 * composite would leave nested TIMETZ values vulnerable to
	 * session-timezone parsing.
	 */
	reconstruction =
		BuildIcebergReadConversion(duckdb_quote_identifier(sourceName),
								   columnTypeId, columnTypeMod);

	if (reconstruction == NULL)
		reconstruction = duckdb_quote_identifier(sourceName);
	else
	{
		/*
		 * The reconstructed expression contains native INTERVAL/TIMETZ
		 * leaves, so the cast target must use their surface representation
		 * rather than the Iceberg storage shape. Every other leaf (including
		 * the storage-diverging uuid->string) is format-independent.
		 */
		castTargetType =
			GetFullDuckDBTypeNameForPGType(MakePGType(columnTypeId,
													  columnTypeMod),
										   DATA_FORMAT_PARQUET);
	}

	return psprintf("CAST(%s AS %s) AS %s",
					reconstruction,
					castTargetType,
					duckdb_quote_identifier(outputName));
}


/*
 * TupleDescToProjectionList converts a PostgreSQL tuple descriptor to
 * projection list in string form.
 *
 * We add explicit casts for types that do not have an equivalent in
 * the source format.
 *
 * storageSchema is the table's persisted Iceberg storage schema (or NULL). It
 * is used to detect columns whose physical storage diverges from the surface
 * type (e.g. a nested uuid stored as string under compatibility_mode), which
 * require an unconditional cast back to the surface type.
 * scanNameSchema names the scan columns and outputNameSchema names the outputs.
 */
char *
TupleDescToProjectionList(TupleDesc tupleDesc, CopyDataFormat sourceFormat,
						  List *formatOptions,
						  ReadRowLocationMode readRowLocationMode,
						  bool emitRowId, bool addCast,
						  DataFileSchema * storageSchema,
						  DataFileSchema * scanNameSchema,
						  DataFileSchema * outputNameSchema)
{
	StringInfoData projection;
	bool		outputCollision = DataFileSchemaHasCaseCollision(outputNameSchema);

	initStringInfo(&projection);

	bool		hasColumns = false;

	for (int attnum = 1; attnum <= tupleDesc->natts; attnum++)
	{
		Form_pg_attribute column = TupleDescAttr(tupleDesc, attnum - 1);

		if (column->attisdropped)
			continue;

		/* we never want to read as varchar in the SELECT clause */
		bool		preferVarchar = false;

		char	   *realName = NameStr(column->attname);
		char	   *sourceName = DuckDBNameForColumn(outputNameSchema, realName,
													 outputCollision);
		char	   *outputName = DuckDBNameForColumn(outputNameSchema, realName,
													 outputCollision);
		Oid			columnTypeId = column->atttypid;
		int			columnTypeMod = column->atttypmod;
		DuckDBTypeInfo duckdbType = ChooseCompatibleDuckDBType(columnTypeId,
															   columnTypeMod,
															   sourceFormat,
															   preferVarchar);

		/*
		 * Columns whose physical storage diverges from the surface type (e.g.
		 * a nested uuid stored as iceberg string under compatibility_mode)
		 * are cast back to the surface type by
		 * BuildStorageToSurfaceProjection, the read-side inverse of the write
		 * path's IcebergWrapQueryWithRewrites.
		 */
		if (sourceFormat == DATA_FORMAT_ICEBERG)
		{
			char	   *divergentProjection =
				BuildStorageToSurfaceProjection(realName, sourceName, outputName,
												columnTypeId,
												columnTypeMod, duckdbType,
												storageSchema);

			if (divergentProjection != NULL)
			{
				if (hasColumns)
					appendStringInfoString(&projection, ", ");

				appendStringInfoString(&projection, divergentProjection);

				hasColumns = true;
				continue;
			}
		}

		/*
		 * Convert every INTERVAL/TIMETZ leaf from its Iceberg storage
		 * representation to the DuckDB surface type before transmission to
		 * PostgreSQL. The conversion recursively handles arrays, composites,
		 * maps, and domains.
		 */
		if (sourceFormat == DATA_FORMAT_ICEBERG)
		{
			char	   *nativeProjection =
				BuildIcebergReadConversion(duckdb_quote_identifier(sourceName),
										   columnTypeId, columnTypeMod);

			if (nativeProjection != NULL)
			{
				const char *castTargetType =
					GetFullDuckDBTypeNameForPGType(MakePGType(columnTypeId,
															  columnTypeMod),
												   DATA_FORMAT_PARQUET);

				if (hasColumns)
					appendStringInfoString(&projection, ", ");

				appendStringInfo(&projection, "CAST(%s AS %s) AS %s",
								 nativeProjection, castTargetType,
								 duckdb_quote_identifier(outputName));

				hasColumns = true;
				continue;
			}
		}

		char	   *columnProjection = BuildColumnProjection(sourceName,
															 outputName,
															 duckdbType,
															 sourceFormat,
															 formatOptions,
															 addCast);

		if (hasColumns)
			appendStringInfoString(&projection, ", ");

		appendStringInfo(&projection, "%s", columnProjection);

		hasColumns = true;
	}

	if (emitRowId)
	{
		appendStringInfo(&projection, "%s_row_id",
						 hasColumns ? ", " : "");
		hasColumns = true;
	}

	if (readRowLocationMode == EMIT_ROW_LOCATION)
	{
		appendStringInfo(&projection, "%s file_row_number, " INTERNAL_FILENAME_COLUMN_NAME,
						 hasColumns ? "," : "");
		hasColumns = true;
	}

	if (!hasColumns)
		/* no columns, fall back to SELECT * */
		return "*";

	return projection.data;
}


/*
 * ChooseCompatibleDuckDBType obtains a DuckDB type name for a given postgres
 * type, and codifies some of our limitations around arrays and decimals.
 *
 * Some postgres types map into a DuckDB type that is not directly available
 * in the storage format. In those cases we set the storageTypeName to the
 * type that can be read from the source, and return the desired DuckDB type.
 */
static DuckDBTypeInfo
ChooseCompatibleDuckDBType(Oid postgresTypeId, int postgresTypeMod,
						   CopyDataFormat sourceFormat, bool preferVarchar)
{
	Oid			elementTypeId = get_element_type(postgresTypeId);
	bool		isArrayType = OidIsValid(elementTypeId);

	char	   *typeModifier = "";

	/*
	 * We can handle an arrayby treating the element type like the type that
	 * was passed in from here on out an add [] to the type name in the end.
	 */
	if (isArrayType)
		postgresTypeId = elementTypeId;

	DuckDBType	duckTypeId = GetDuckDBTypeForPGType(MakePGType(postgresTypeId, postgresTypeMod));

	if (duckTypeId == DUCKDB_TYPE_INVALID)
	{
		/* treat unmappable types as text, maybe PostgreSQL can parse them */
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
		}
		else
		{
			/* explicit precision which is too big for us */
			duckTypeId = DUCKDB_TYPE_VARCHAR;
		}
	}
	else if (duckTypeId == DUCKDB_TYPE_BLOB &&
			 sourceFormat != DATA_FORMAT_PARQUET &&
			 sourceFormat != DATA_FORMAT_ICEBERG)
	{
		/*
		 * We currently treat bytea as text in JSON/CSV, because DuckDB's
		 * bytea text format is subtly different from PostgreSQL's text
		 * format. In particular, It needs a separate \x for every 2 hex
		 * characters, otherwise it interprets the characters as ASCII bytes,
		 * so something like \xabab would be interpreted differently between
		 * PG and DuckDB.
		 *
		 * For Parquet we can handle bytea directly, since there is no parsing
		 * we need to do.
		 *
		 * We should find a way to remove this, because it can cause issues
		 * when pushing down operations on bytea: Old repo: issues/337
		 */
		duckTypeId = DUCKDB_TYPE_VARCHAR;
	}
	else if (duckTypeId == DUCKDB_TYPE_STRUCT || duckTypeId == DUCKDB_TYPE_MAP || isArrayType)
	{
		if (sourceFormat == DATA_FORMAT_CSV)
		{
			/*
			 * In CSV, all values are encoded as text. It is theoretically
			 * possible to convert text into a nested type, but we would
			 * prefer to only support the PostgreSQL serialization format and
			 * we cannot currently parse that from DuckDB. We therefore tread
			 * nested types as pure text. If they are returned from DuckDB to
			 * PostgreSQL, then PostgreSQL can still parse them.
			 *
			 * We should find a way to remove this, because it can cause
			 * issues when pushing down operations on struct/map/arrays: Old
			 * repo: issues/337
			 */
			duckTypeId = DUCKDB_TYPE_VARCHAR;
		}
		else if (sourceFormat == DATA_FORMAT_JSON)
		{
			/*
			 * In JSON, nested types are encoded as JSON. We therefore prefer
			 * to always treat nested types as nested types.
			 */
			preferVarchar = false;
		}
		else
		{
			/* Parquet can handle STRUCT/MAP directly */
		}
	}

	/*
	 * Caller asked for VARCHAR only (presumably does not do any pushdown),
	 * and we did not find a reason to disagree.
	 */
	if (preferVarchar)
		return VARCHAR_TYPE;

	char	   *typeName;

	if (duckTypeId == DUCKDB_TYPE_STRUCT || duckTypeId == DUCKDB_TYPE_MAP)
		typeName = psprintf("%s%s",
							GetFullDuckDBTypeNameForPGType(MakePGType(postgresTypeId, postgresTypeMod),
														   sourceFormat),
							isArrayType ? "[]" : "");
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


/*
 * GuessStorageType makes an informed guess on what we expect the storage type
 * to be for a given engine type in the source format.
 *
 * Ideally, we'd know exactly how a field is stored in the data source,
 * such that we can introduce the appropriate cast.
 */
static DuckDBTypeInfo
GuessStorageType(DuckDBTypeInfo engineType, CopyDataFormat sourceFormat)
{
	DuckDBTypeInfo storageType = engineType;

	if (engineType.typeId == DUCKDB_TYPE_GEOMETRY)
	{
		if (sourceFormat == DATA_FORMAT_PARQUET ||
			sourceFormat == DATA_FORMAT_ICEBERG)
		{
			/*
			 * Geometry is stored as a WKB blob in Parquet, we ask for it as
			 * BLOB such that we can call ST_GeomFromWKB
			 */
			storageType.typeId = DUCKDB_TYPE_BLOB;
			storageType.typeName = engineType.isArrayType ? "BLOB[]" : "BLOB";
		}
		else if (sourceFormat == DATA_FORMAT_JSON ||
				 sourceFormat == DATA_FORMAT_CSV)
		{
			/*
			 * Geometry is stored as a GeoJSON in JSON, we ask for it as
			 * VARCHAR such that we can call ST_GeomFromGeoJSON.
			 *
			 * Geometry is stored as WKT in CSV, we ask for it as VARCHAR such
			 * that we can call ST_GeomFromText
			 */
			storageType.typeId = DUCKDB_TYPE_VARCHAR;
			storageType.typeName = engineType.isArrayType ? "VARCHAR[]" : "VARCHAR";
		}
	}
	else if (engineType.typeId == DUCKDB_TYPE_INTERVAL)
	{
		if (sourceFormat == DATA_FORMAT_ICEBERG)
		{
			/*
			 * Iceberg stores intervals as struct(months, days, microseconds)
			 * in Parquet data files. We read as STRUCT and convert back to
			 * INTERVAL. Plain Parquet files use DuckDB's native INTERVAL
			 * type.
			 */
			storageType.typeId = DUCKDB_TYPE_STRUCT;
			storageType.typeName = engineType.isArrayType ?
				"STRUCT(months BIGINT, days BIGINT, microseconds BIGINT)[]" :
				"STRUCT(months BIGINT, days BIGINT, microseconds BIGINT)";
		}
	}
	else if (engineType.typeId == DUCKDB_TYPE_TIME_TZ)
	{
		if (sourceFormat == DATA_FORMAT_ICEBERG)
		{
			/*
			 * TimeTZ is stored as TIME (UTC-normalized) in Iceberg. Read as
			 * TIME and let DuckDB cast to TIMETZ in the projection.
			 */
			storageType.typeId = DUCKDB_TYPE_TIME;
			storageType.typeName = engineType.isArrayType ? "TIME[]" : "TIME";
		}
	}

	return storageType;
}


/*
 * BuildColumnProjection creates a string to retrieve the given column from a
 * read function like read_parquet. For certain types, we may apply an extra
 * conversion to cast to the engine type.
 *
 * If addCast is set to false, we append the name of the target column after any
 * interpolated function call.  This is required because if caller is doing to
 * do its own casting or alias then we end up with invalid/weird expressions
 * here, such as:
 *
 * ST_AsWKB(geom :: BLOB) AS geom :: geometry AS geom
 *
 * Since only the caller knows whether it will be doing that, it will tell us
 * if we need to add our own column aliasing in this case.
 */
static char *
BuildColumnProjection(char *sourceName,
					  char *outputName,
					  DuckDBTypeInfo engineType,
					  CopyDataFormat sourceFormat,
					  List *formatOptions,
					  bool addCast)
{
	bool		sameName = strcmp(sourceName, outputName) == 0;
	char	   *columnAliasString = (!addCast || !sameName) ?
		psprintf(" AS %s", duckdb_quote_identifier(outputName)) : "";

	if (engineType.typeId == DUCKDB_TYPE_GEOMETRY && !engineType.isArrayType)
	{
		/*
		 * Geometry requires special casts using spatial functions
		 */
		if (FormatUsesParquet(sourceFormat))
			/* assume geometry in Parquet is stored as WKB blob */
			return psprintf("ST_GeomFromWKB(%s::blob)%s",
							duckdb_quote_identifier(sourceName),
							columnAliasString);

		if (sourceFormat == DATA_FORMAT_CSV)
			/* assume geometry in JSON is stored as WKT */
			return psprintf("ST_GeomFromText(%s)%s", duckdb_quote_identifier(sourceName),
							columnAliasString);

		if (sourceFormat == DATA_FORMAT_JSON)
			/* assume geometry in JSON is stored as GeoJSON */
			return psprintf("ST_GeomFromGeoJSON(%s)%s", duckdb_quote_identifier(sourceName),
							columnAliasString);

		/*
		 * GDAL data scans always use keep_wkb=true so geometry arrives as raw
		 * WKB BLOB, and hex(TRY_CAST(... AS BLOB)) hands it to PostGIS
		 * unparsed. That is deliberate: DuckDB's GEOMETRY has no
		 * representation for the curve types GDAL sources use (a MultiCurve
		 * makes st_read itself fail with "Unsupported geometry type in WKB"),
		 * while PostGIS reads them. The cost is that the projection is
		 * VARCHAR, so a pushed-down spatial function on the column does not
		 * bind in DuckDB, which is why geometry columns of a GDAL table are
		 * not shippable.
		 *
		 * The ST_AsHexWKB fallback exists for safety but should not be
		 * reached.
		 */
		if (sourceFormat == DATA_FORMAT_GDAL)
			return psprintf("COALESCE(hex(TRY_CAST(%s AS BLOB)), ST_AsHexWKB(TRY_CAST(%s AS GEOMETRY)))%s",
							duckdb_quote_identifier(sourceName),
							duckdb_quote_identifier(sourceName),
							columnAliasString);
	}

	if (sourceFormat == DATA_FORMAT_LOG)
	{
		if (engineType.typeId == DUCKDB_TYPE_TIMESTAMP_TZ ||
			engineType.typeId == DUCKDB_TYPE_TIMESTAMP)
		{
			char	   *timestampFormat = GetLogTimestampFormat(formatOptions);

			if (timestampFormat != NULL)
				return psprintf("strptime(%s, %s)%s",
								duckdb_quote_identifier(sourceName),
								quote_literal_cstr(timestampFormat),
								columnAliasString);
		}

		if (engineType.typeId != DUCKDB_TYPE_VARCHAR)
			return psprintf("try_cast(%s AS %s)%s",
							duckdb_quote_identifier(sourceName),
							engineType.typeName,
							columnAliasString);
	}

	if (addCast)
	{
		/*
		 * Sometimes we want to enforce (coerce or error) types in DuckDB. In
		 * particular, during a COPY FROM that gets pushed down, we need to
		 * make sure we produce Parquet files with the correct types, even if
		 * the source file does not 100% match.
		 */
		return psprintf("%s::%s AS %s",
						duckdb_quote_identifier(sourceName),
						engineType.typeName,
						duckdb_quote_identifier(outputName));

	}
	else if (!sameName)
		return psprintf("%s AS %s",
						duckdb_quote_identifier(sourceName),
						duckdb_quote_identifier(outputName));
	else
	{
		/* no cast needed */
		return psprintf("%s", duckdb_quote_identifier(sourceName));
	}
}


/*
 * PathListToString converts a list of paths to a single string that can
 * be used in a pgduck SQL query.
 */
char *
PathListToString(List *paths)
{
	if (list_length(paths) == 1)
		return quote_literal_cstr(linitial(paths));

	StringInfoData result;

	initStringInfo(&result);

	appendStringInfoChar(&result, '[');

	bool		addComma = false;

	ListCell   *pathCell = NULL;

	foreach(pathCell, paths)
	{
		char	   *path = lfirst(pathCell);

		appendStringInfo(&result, "%s %s",
						 addComma ? "," : "",
						 quote_literal_cstr(path));

		addComma = true;
	}

	appendStringInfoChar(&result, ']');

	return result.data;
}


/*
 * CopyOptionsToReadCSVParams converts a list of COPY options to read_csv
 * arguments to be used in a query string.
 */
char *
CopyOptionsToReadCSVParams(List *copyOptions)
{
	StringInfoData command;

	initStringInfo(&command);

	ListCell   *optionCell = NULL;

	foreach(optionCell, copyOptions)
	{
		DefElem    *option = lfirst(optionCell);

		if (strcmp(option->defname, "header") == 0)
		{
			CopyHeaderChoice choice =
				GetCopyHeaderChoice(option, true);

			appendStringInfo(&command, ", header=%s",
							 choice == COPY_HEADER_FALSE ? "false" : "true");
		}
		else if (strcmp(option->defname, "delimiter") == 0)
		{
			char	   *delimiter = defGetString(option);

			appendStringInfo(&command, ", delim=%s",
							 quote_literal_cstr(delimiter));
		}
		else if (strcmp(option->defname, "quote") == 0)
		{
			char	   *quote = defGetString(option);

			appendStringInfo(&command, ", quote=%s",
							 quote_literal_cstr(quote));
		}
		else if (strcmp(option->defname, "escape") == 0)
		{
			char	   *escape = defGetString(option);

			appendStringInfo(&command, ", escape=%s",
							 quote_literal_cstr(escape));
		}
		else if (strcmp(option->defname, "null") == 0)
		{
			char	   *null = defGetString(option);

			appendStringInfo(&command, ", nullstr=%s",
							 quote_literal_cstr(null));
		}
		else if (strcmp(option->defname, "new_line") == 0)
		{
			char	   *new_line = defGetString(option);

			appendStringInfo(&command, ", new_line=%s",
							 quote_literal_cstr(new_line));
		}
		else if (strcmp(option->defname, "skip") == 0)
		{
			int64		skip = defGetInt64(option);

			appendStringInfo(&command, ", skip=" INT64_FORMAT, skip);
		}
		else if (strcmp(option->defname, "null_padding") == 0)
		{
			bool		null_padding = defGetBoolean(option);

			appendStringInfo(&command, ", null_padding=%s",
							 null_padding ? "true" : "false");
		}
		else if (strcmp(option->defname, "allow_quoted_nulls") == 0)
		{
			/*
			 * Synthetic option (not a real COPY option) carried by both the
			 * internal-read options and the normalized external ones.
			 * DuckDB's read_csv() defaults allow_quoted_nulls to true, which
			 * collapses a quoted field matching the null string to SQL NULL.
			 * Setting it to false makes quoted values read as their literal
			 * text, which is what both callers need: our own exchange format
			 * force-quotes any value matching the null sentinel (\N) so that
			 * quoting is what separates a SQL NULL from the literal string
			 * "\N", and PostgreSQL's COPY applies the same rule to external
			 * CSV, where "" is an empty string and a bare empty field is
			 * NULL.
			 */
			bool		allow_quoted_nulls = defGetBoolean(option);

			appendStringInfo(&command, ", allow_quoted_nulls=%s",
							 allow_quoted_nulls ? "true" : "false");
		}
	}

	return command.data;
}


/*
 * AppendReadCSVTail - shared tail of read_csv(...) construction.
 *
 * Emits the max_line_size / parallel-disable / columns-map / csv-options
 * suffix shared by AppendReadCSVClause and AppendReadCSVListClause, plus
 * the closing paren.  The caller is responsible for emitting the leading
 * "read_csv(<path-expr>" prefix.
 */
static void
AppendReadCSVTail(StringInfo buf, int maxLineSize, const char *columnsMap,
				  List *csvOptions)
{
	if (maxLineSize > 0)
	{
		/* use maxLineSize + 1 to include end-of-line */
		int64		lineSizeLimit = (int64) maxLineSize + 1;

		/*
		 * Pin buffer_size as well as max_line_size.
		 *
		 * DuckDB reads a CSV in chunks and, given only max_line_size, sizes
		 * each chunk to hold 16 lines of that length -- allocated in one
		 * piece, regardless of how large the file really is.  A file holding
		 * a few very wide rows therefore costs the same up-front allocation
		 * as one holding thousands.  Since we serialize bytea as four bytes
		 * per input byte, a single 10MB bytea makes a 40MB line and DuckDB
		 * asks for 640MB to read a file that may only hold 76MB, which is
		 * enough to OOM the query engine outright.
		 *
		 * Setting buffer_size suppresses that rule, since DuckDB only derives
		 * it when buffer_size was left alone.  We ask for a few lines' worth
		 * and never less than DuckDB's own default, so ordinary row widths
		 * read exactly as before and only the wide-line case gets a smaller
		 * request.  It has to be a multiple of the line size rather than the
		 * line size itself: a value spanning a buffer boundary cannot be
		 * referenced in place and is copied into the vector's string heap, so
		 * a buffer only as large as one line makes every wide value pay for a
		 * copy.
		 */
		int64		bufferSize = Max(DEFAULT_DUCKDB_CSV_BUFFER_SIZE,
									 PGLAKE_CSV_BUFFER_LINE_MULTIPLE *
									 lineSizeLimit);

		appendStringInfo(buf,
						 ", max_line_size=" INT64_FORMAT
						 ", buffer_size=" INT64_FORMAT,
						 lineSizeLimit, bufferSize);
	}

	/*
	 * We might hit errors in DuckDB 0.9.2 for long lines and we see excessive
	 * (infinite?) runtime for 0.10.0 when using parallel CSV reads.  Use the
	 * default max_line_size in DuckDB as a safety threshold.
	 */
	if (maxLineSize > DEFAULT_DUCKDB_MAX_LINE_SIZE)
	{
		appendStringInfoString(buf, ", parallel=false");
	}

	if (columnsMap != NULL)
	{
		appendStringInfo(buf, ", columns=%s", columnsMap);

		/*
		 * A columns map is only supplied when reading a CSV we wrote
		 * ourselves, so the schema and dialect are already fully specified
		 * above.  Turn the sniffer off: with only a columns map (no explicit
		 * dateformat) DuckDB still auto-detects the date/timestamp format
		 * from a sample, and a text column holding a non-ISO, date-looking
		 * string (e.g. "12/25/2020") can make it pick %m/%d/%Y and then fail
		 * to parse a real ISO date column ("2021-03-10").  Disabling
		 * auto_detect keeps DuckDB's default ISO casting, which also handles
		 * BC / out-of-range / infinity dates that a fixed dateformat string
		 * would reject.
		 */
		appendStringInfoString(buf, ", auto_detect=false");
	}
	else
	{
		/* infer columns and their types automatically */
		appendStringInfoString(buf, ", auto_detect=true");
	}

	appendStringInfoString(buf, CopyOptionsToReadCSVParams(csvOptions));

	appendStringInfoChar(buf, ')');
}


/*
 * AppendReadCSVClause - append a complete read_csv(...) clause to buf.
 *
 * Builds the DuckDB read_csv() expression used to read back a CSV file
 * that was previously written with InternalCSVOptions.  This centralises
 * the max_line_size / parallel-disable / columns-map / CSV-options logic.
 *
 * filePath    - unquoted path; will be quoted internally
 * maxLineSize - observed max line size from writing; pass -1 to omit
 * columnsMap  - pre-built DuckDB {col:type,...} string; NULL → auto_detect
 * csvOptions  - COPY options list (e.g. from InternalCSVReadOptions)
 */
void
AppendReadCSVClause(StringInfo buf, const char *filePath,
					int maxLineSize, const char *columnsMap,
					List *csvOptions)
{
	appendStringInfo(buf, "read_csv(%s", quote_literal_cstr(filePath));
	AppendReadCSVTail(buf, maxLineSize, columnsMap, csvOptions);
}


/*
 * AppendReadCSVListClause - append a read_csv(...) clause for a list of paths.
 *
 * Variant of AppendReadCSVClause for cases where multiple CSV files share
 * a schema and should be scanned as one logical input (e.g. several batches
 * for the same relation).  maxLineSize must be the maximum across all paths.
 * filePaths is a List of char * and must be non-empty.
 */
void
AppendReadCSVListClause(StringInfo buf, List *filePaths,
						int maxLineSize, const char *columnsMap,
						List *csvOptions)
{
	Assert(filePaths != NIL);

	appendStringInfo(buf, "read_csv(%s", PathListToString(filePaths));
	AppendReadCSVTail(buf, maxLineSize, columnsMap, csvOptions);
}


/*
 * GetLogFormatRegex returns the regular expression to use for the given
 * log format.
 */
static char *
GetLogFormatRegex(List *options)
{
	DefElem    *logFormatOption = GetOption(options, "log_format");

	if (logFormatOption == NULL)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("no log_format option specified in log table")));

	char	   *logFormat = defGetString(logFormatOption);

	if (strcmp(logFormat, "s3") == 0)
	{
		return					/* bucket_owner */
			"^([^ ]+) "
		/* bucket_name */
			"([^ ]+) "
		/* timestamp */
			"\\[([0-9/A-Za-z: +]+)\\] "
		/* remote_ip */
			"([^ ]+) "
		/* requester */
			"([^ ]+) "
		/* request_id */
			"([^ ]+) "
		/* operation */
			"([^ ]+) "
		/* s3_key */
			"([^ ]+) "
		/* request_uri */
			"\"?([^\"]*|-)\"? "
		/* http_status */
			"([^ ]+) "
		/* s3_errorcode */
			"([^ ]+) "
		/* bytes_sent */
			"(\\d+|-) "
		/* object_size */
			"(\\d+|-) "
		/* total_time */
			"(\\d+|-) "
		/* turn_around_time */
			"(\\d+|-) "
		/* referer */
			"\"?([^\"]*|-)\"? "
		/* user_agent */
			"\"?([^\"]*|-)\"? "
		/* version_id */
			"([^ ]+) "
		/* host_id */
			"([^ ]+) "
		/* sigver */
			"([^ ]+) "
		/* ciphersuite */
			"([^ ]+) "
		/* auth_type */
			"([^ ]+) "
		/* host_header */
			"([^ ]+) "
		/* tls_version */
			"([^ ]+) "
		/* access_point_arn */
			"([^ ]+) "
		/* acl_required */
			"([^ ]+)"
		/* extra */
			"(.*)$";
	}
	else
	{
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("unrecognized log_format value: %s", logFormat)));
		return NULL;
	}
}


/*
 * GetLogTimestampFormat returns the format to use for timestamps.
 */
static char *
GetLogTimestampFormat(List *options)
{
	DefElem    *logFormatOption = GetOption(options, "log_format");

	if (logFormatOption == NULL)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("no log_format option specified in log table")));

	char	   *logFormat = defGetString(logFormatOption);

	if (strcmp(logFormat, "s3") == 0)
		return "%d/%b/%Y:%H:%M:%S %z";
	else
		return NULL;
}

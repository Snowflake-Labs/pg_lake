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

#include "common/int.h"

#include "pg_lake/extensions/pg_lake_engine.h"
#include "pg_lake/iceberg/metadata_operations.h"
#include "pg_lake/data_file/data_files.h"
#include "pg_lake/partitioning/partition_spec_catalog.h"
#include "pg_lake/iceberg/catalog.h"
#include "pg_lake/iceberg/data_file_stats.h"
#include "pg_lake/fdw/partition_transform.h"
#include "pg_lake/fdw/data_files_catalog.h"
#include "pg_lake/fdw/schema_operations/field_id_mapping_catalog.h"
#include "pg_lake/fdw/snapshot.h"
#include "pg_lake/fdw/schema_operations/register_field_ids.h"
#include "pg_lake/parquet/leaf_field.h"
#include "pg_lake/rest_catalog/rest_catalog.h"
#include "pg_lake/transaction/track_iceberg_metadata_changes.h"
#include "pg_lake/transaction/transaction_hooks.h"
#include "pg_lake/iceberg/iceberg_type_binary_serde.h"
#include "pg_lake/iceberg/iceberg_field.h"
#include "pg_lake/util/numeric.h"

#ifdef USE_ASSERT_CHECKING
static void EnsureIcebergPartitionMetadataInSync(Oid relationId, int largestSpecId,
												 int currentSpecId,
												 int largestPartitionFieldId);
static void AssertInternalAndExternalIcebergStatsMatchForAllDataFiles(Oid relationId, bool dataOnly, List *internalDataFiles);
static void AssertInternalAndExternalIcebergDataFileColumnStatsMatch(List *internalColumnStatsList,
																	 List *externalLowerBounds,
																	 List *externalUpperBounds);
static void NormalizeColumnBound(Field * field, unsigned char *externalValue,
								 size_t externalLen, unsigned char **normalizedValue,
								 size_t *normalizedLen);
static void NormalizePartitionFieldValue(IcebergScalarAvroType internalType,
										 unsigned char *externalValue,
										 size_t externalLen,
										 unsigned char **normalizedValue,
										 size_t *normalizedLen);
static List *RemoveDroppedFieldBounds(const List *existingLeafFields, ColumnBound * bounds, size_t boundsLen);
static void AssertInternalAndExternalNullCountsMatch(const List *existingLeafFields,
													 TableDataFile * internalDataFile,
													 DataFile * externalDataFile);
static int	TableDataFileCompare(const ListCell *a, const ListCell *b);
static int	DataFileCompare(const ListCell *a, const ListCell *b);
static int	DataFileColumnStatsCompare(const ListCell *a, const ListCell *b);
static int	PartitionFieldCompare(const ListCell *a, const ListCell *b);
static List *PartitionArrayToList(PartitionField * fields, size_t fieldsLength);
static int	ColumnBoundCompare(const ListCell *a, const ListCell *b);
static void DataFileToTableScanList(List *dataFileList, List **fileScans,
									List **positionDeletes);
static void ErrorIfIcebergMetadataIsOutOfSync(Oid relationId, List *fileScans,
											  List *positionDeleteScans);
static int	ComparePgLakeFileScan(const ListCell *p1, const ListCell *p2);
static void ErrorIfScanListsAreNotEqual(List *scanList1, List *scanList2, const char *scanType);
static void AssertInternalAndExternalTableSchemaMatch(Oid relationId, DataFileSchema * internalSchema);
static int	FieldCompare(const ListCell *a, const ListCell *b);
static void AssertInternalAndExternalLeafFieldsMatch(Oid relationId, List *internalLeafFields);
static unsigned char *SerializeColumnBoundTextForTypePromotion(char *columnBoundText,
															   Field * field,
															   size_t externalBoundLen,
															   size_t *binaryLen);

#endif


/*
* ExternalHeavyAssertsOnIcebergMetadataChange is the entry point for many
* heavy assertions where we compare the internal metadata
* state (e.g., lake_table.files) vs the
* data files pointed by metadata.json for a given iceberg
* table.
* We call these as heavy asserts as they require significant
* time to run, so we only enable it in builds with assertions
* as well as protected by a GUC. We enable the GUC in the CI
* pipelines, not in local development environments.
*/
void
ExternalHeavyAssertsOnIcebergMetadataChange(void)
{
#ifdef USE_ASSERT_CHECKING

	if (!EnableHeavyAsserts)
	{
		return;
	}

	HTAB	   *trackedRelations = GetTrackedIcebergMetadataOperations();

	if (trackedRelations == NULL)
	{
		return;
	}

	HASH_SEQ_STATUS status;
	TableMetadataOperationTracker *opTracker;

	hash_seq_init(&status, trackedRelations);
	while ((opTracker = hash_seq_search(&status)) != NULL)
	{
		Oid			relationId = opTracker->relationId;

		/* relation is dropped */
		if (!RelationExistsInTheIcebergCatalog(relationId))
			continue;

		IcebergCatalogType catalogType = GetIcebergCatalogType(relationId);

		if (catalogType == REST_CATALOG_READ_WRITE)
		{
			/*
			 * We apply changes for writable rest catalog table in
			 * Post-commit, so it is not possible to read catalogs at that
			 * point. Instead, we implement a similar check in python
			 * regression tests.
			 */
			continue;
		}

		if (opTracker->relationDataFileChanged)
		{
			bool		dataOnly = false;

			List	   *dataFiles =
				GetTableDataFilesFromCatalog(relationId, dataOnly,
											 false, false, NULL);

			AssertInternalAndExternalIcebergStatsMatchForAllDataFiles(relationId, dataOnly, dataFiles);

			List	   *assertFileScans = NIL;
			List	   *assertPositionDeleteScans = NIL;

			DataFileToTableScanList(dataFiles, &assertFileScans, &assertPositionDeleteScans);

			ErrorIfIcebergMetadataIsOutOfSync(relationId, assertFileScans, assertPositionDeleteScans);
		}
		else if (opTracker->relationPartitionByChanged)
		{
			int			currentSpecId = GetCurrentSpecId(relationId);
			int			largestSpecId = GetLargestSpecId(relationId);
			int			largestPartitionFieldId = GetLargestPartitionFieldId(relationId);

			EnsureIcebergPartitionMetadataInSync(relationId, currentSpecId, largestSpecId, largestPartitionFieldId);
		}
		else if (opTracker->relationCreated || opTracker->relationAltered)
		{
			DataFileSchema *schema = GetDataFileSchemaForInternalIcebergTable(relationId);

			AssertInternalAndExternalTableSchemaMatch(relationId, schema);

			List	   *leafFields = GetLeafFieldsForInternalIcebergTable(relationId);

			AssertInternalAndExternalLeafFieldsMatch(relationId, leafFields);
		}
	}
#endif
}





#ifdef USE_ASSERT_CHECKING
/*
* EnsureIcebergPartitionMetadataInSync checks if the iceberg metadata
* is in sync with the lake_table partition_specs and
* partition_fields tables. If not, it raises an error.
*/
static void
EnsureIcebergPartitionMetadataInSync(Oid relationId, int currentSpecId, int largestSpecId, int largestPartitionFieldId)
{
	char	   *currentMetadataPath = GetIcebergMetadataLocation(relationId, false);
	IcebergTableMetadata *metadata = ReadIcebergTableMetadata(currentMetadataPath);

	if (metadata->default_spec_id != currentSpecId)
	{
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("Iceberg spec id in metadata.json and lake_table.partition_specs "
							   "is not in sync: %d != %d", metadata->default_spec_id, currentSpecId)));
	}

	IcebergPartitionSpec *latestSpec = &metadata->partition_specs[metadata->partition_specs_length - 1];

	if (latestSpec->spec_id != largestSpecId)
	{
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("Largest spec id and largest partition spec field id in "
							   "is not in sync: %d != %d", latestSpec->spec_id, largestSpecId)));
	}

	if (metadata->last_partition_id != largestPartitionFieldId)
	{
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("Iceberg partition field id in metadata.json and "
							   "lake_table.partition_specs is not in sync: %d != %d",
							   metadata->last_partition_id, largestPartitionFieldId)));
	}

	if (latestSpec->fields_length > 0)
	{
		IcebergPartitionSpecField *latestField = &latestSpec->fields[latestSpec->fields_length - 1];

		if (latestField->field_id != largestPartitionFieldId)
		{
			ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
							errmsg("Iceberg partition field id in metadata.json and "
								   PARTITION_FIELDS_TABLE_QUALIFIED " is not in sync: %d != %d",
								   latestField->field_id, largestPartitionFieldId)));
		}

		for (int fieldIndex = 0; fieldIndex < latestSpec->fields_length; fieldIndex++)
		{
			IcebergPartitionSpecField *field = &latestSpec->fields[fieldIndex];
			IcebergPartitionSpecField *fieldFromCatalog =
				GetIcebergPartitionFieldFromCatalog(relationId, field->field_id);

			/* error if we get NULL from catalog */
			if (fieldFromCatalog == NULL)
			{
				ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
								errmsg("Iceberg partition field id in metadata.json and "
									   PARTITION_FIELDS_TABLE_QUALIFIED " is not in sync: %d != %d",
									   field->field_id, fieldFromCatalog->field_id)));
			}

			/* error if fieldIds are not equal */
			if (field->field_id != fieldFromCatalog->field_id)
			{
				ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
								errmsg("Iceberg partition field id in metadata.json and "
									   PARTITION_FIELDS_TABLE_QUALIFIED " is not in sync: %d != %d",
									   field->field_id, fieldFromCatalog->field_id)));
			}

			/* error if names are not equal */
			if (strcmp(field->name, fieldFromCatalog->name) != 0)
			{
				ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
								errmsg("Iceberg partition field name in metadata.json and "
									   PARTITION_FIELDS_TABLE_QUALIFIED " is not in sync: %s != %s",
									   field->name, fieldFromCatalog->name)));
			}

			/* error if transforms are not equal */
			if (strcmp(field->transform, fieldFromCatalog->transform) != 0)
			{
				ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
								errmsg("Iceberg partition field transform in metadata.json and "
									   PARTITION_FIELDS_TABLE_QUALIFIED " is not in sync: %s != %s",
									   field->transform, fieldFromCatalog->transform)));
			}

			/* error if sourceIds are not equal */
			if (field->source_id != fieldFromCatalog->source_id)
			{
				ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
								errmsg("Iceberg partition field source id in metadata.json and "
									   PARTITION_FIELDS_TABLE_QUALIFIED " is not in sync: %d != %d",
									   field->source_id, fieldFromCatalog->source_id)));
			}

			/* error if sourceIds are not equal */
			if (field->source_ids_length != fieldFromCatalog->source_ids_length)
			{
				ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
								errmsg("Iceberg partition field source ids length in metadata.json and "
									   PARTITION_FIELDS_TABLE_QUALIFIED " is not in sync: %zu != %zu",
									   field->source_ids_length, fieldFromCatalog->source_ids_length)));
			}

			for (int sourceIdIndex = 0; sourceIdIndex < field->source_ids_length; sourceIdIndex++)
			{
				if (field->source_ids[sourceIdIndex] != fieldFromCatalog->source_ids[sourceIdIndex])
				{
					ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
									errmsg("Iceberg partition field source ids in metadata.json and "
										   PARTITION_FIELDS_TABLE_QUALIFIED " is not in sync: %d != %d",
										   field->source_ids[sourceIdIndex], fieldFromCatalog->source_ids[sourceIdIndex])));
				}
			}

		}
	}
}


/*
 * AssertInternalAndExternalIcebergStatsMatchForAllDataFiles checks if the internal and external
 * iceberg data file stats match for all data files.
 */
static void
AssertInternalAndExternalIcebergStatsMatchForAllDataFiles(Oid relationId, bool dataOnly, List *internalDataFiles)
{
	PgLakeTableProperties properties = GetPgLakeTableProperties(relationId);

	/* only iceberg tables has stats at internal catalog */
	if (properties.tableType != PG_LAKE_ICEBERG_TABLE_TYPE)
	{
		return;
	}

	/* fetch external data files and convert them to TableDataFile */
	char	   *metadataPath = GetIcebergMetadataLocation(relationId, false);
	IcebergTableMetadata *metadata = ReadIcebergTableMetadata(metadataPath);

	List	   *externalDataFiles = NIL;
	List	   *externalDeletionFiles = NIL;

	FetchAllDataAndDeleteFilesFromCurrentSnapshot(metadata, &externalDataFiles,
												  &externalDeletionFiles);
	/* internal files will contain deletion files as well */
	if (!dataOnly)
		externalDataFiles = list_concat(externalDataFiles, externalDeletionFiles);

	/* sort internal and external data files to compare them */
	List	   *internalDataFilesCopy = list_copy(internalDataFiles);

	list_sort(internalDataFilesCopy, TableDataFileCompare);
	list_sort(externalDataFiles, DataFileCompare);

	if (list_length(internalDataFilesCopy) != list_length(externalDataFiles))
	{
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("internal and external iceberg data files count mismatch %d %d",
						list_length(internalDataFilesCopy),
						list_length(externalDataFiles))));
	}

	List	   *existingLeafFields = GetLeafFieldsForInternalIcebergTable(relationId);

	ListCell   *internalDataFileCell = NULL;
	ListCell   *externalDataFileCell = NULL;

	forboth(internalDataFileCell, internalDataFilesCopy,
			externalDataFileCell, externalDataFiles)
	{
		TableDataFile *internalDataFile = lfirst(internalDataFileCell);

		DataFile   *externalDataFile = lfirst(externalDataFileCell);

		if (strcmp(internalDataFile->path, externalDataFile->file_path) != 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file path mismatch %s-%s",
							internalDataFile->path,
							externalDataFile->file_path)));
		}

		if (internalDataFile->content != (DataFileContent) externalDataFile->content)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file content mismatch")));
		}

		if (externalDataFile->lower_bounds_length != externalDataFile->upper_bounds_length)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("external iceberg data file lower and upper bounds length mismatch")));
		}

		if (internalDataFile->stats.rowCount != externalDataFile->record_count)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file stats row count mismatch")));
		}

		if (internalDataFile->stats.fileSize != externalDataFile->file_size_in_bytes)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file stats file size mismatch")));
		}

		/*
		 * dropped fields' bounds do not exist in internal column stats so
		 * filter out them from external bounds
		 */
		List	   *externalLowerBounds = RemoveDroppedFieldBounds(existingLeafFields,
																   externalDataFile->lower_bounds,
																   externalDataFile->lower_bounds_length);
		List	   *externalUpperBounds = RemoveDroppedFieldBounds(existingLeafFields,
																   externalDataFile->upper_bounds,
																   externalDataFile->upper_bounds_length);

		Assert(list_length(externalLowerBounds) == list_length(externalUpperBounds));

		/*
		 * Filter out internal column stats whose bounds were not written to
		 * the Iceberg metadata.  The write path
		 * (SetColumnBoundsFromDataFileStats) only emits a column's bounds
		 * when ShouldWriteColumnBounds allows it and BOTH lower and upper
		 * serialize successfully, so we must apply the same predicates here.
		 */
		List	   *internalColumnStatsList = NIL;
		ListCell   *statsCell;

		foreach(statsCell, internalDataFile->stats.columnStats)
		{
			DataFileColumnStats *colStats = lfirst(statsCell);

			if (colStats->lowerBoundText == NULL)
				Assert(colStats->upperBoundText == NULL);

			if (!ShouldWriteColumnBounds(&colStats->leafField))
				continue;

			if (!CanSerializeColumnBound(colStats->lowerBoundText,
										 colStats->leafField.field))
				continue;

			if (!CanSerializeColumnBound(colStats->upperBoundText,
										 colStats->leafField.field))
				continue;

			internalColumnStatsList = lappend(internalColumnStatsList, colStats);
		}

		if ((size_t) list_length(internalColumnStatsList) != list_length(externalLowerBounds))
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file column stats count mismatch %d %d",
							list_length(internalColumnStatsList),
							list_length(externalLowerBounds))));
		}

		AssertInternalAndExternalIcebergDataFileColumnStatsMatch(internalColumnStatsList,
																 externalLowerBounds,
																 externalUpperBounds);

		AssertInternalAndExternalNullCountsMatch(existingLeafFields,
												 internalDataFile,
												 externalDataFile);

		if (internalDataFile->partition->fields_length != externalDataFile->partition.fields_length)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file partition fields length mismatch %zu %zu %s",
							internalDataFile->partition->fields_length,
							externalDataFile->partition.fields_length,
							internalDataFile->path)));
		}

		List	   *internalPartitionFields = PartitionArrayToList(internalDataFile->partition->fields,
																   internalDataFile->partition->fields_length);
		List	   *externalPartitionFields = PartitionArrayToList(externalDataFile->partition.fields,
																   externalDataFile->partition.fields_length);

		list_sort(internalPartitionFields, PartitionFieldCompare);
		list_sort(externalPartitionFields, PartitionFieldCompare);

		/* now compare individual partition fields */
		ListCell   *lc1,
				   *lc2;

		forboth(lc1, internalPartitionFields,
				lc2, externalPartitionFields)
		{
			PartitionField *internalPartitionField = lfirst(lc1);
			PartitionField *externalPartitionField = lfirst(lc2);

			if (internalPartitionField->field_id != externalPartitionField->field_id)
			{
				ereport(ERROR,
						(errcode(ERRCODE_INTERNAL_ERROR),
						 errmsg("internal and external iceberg data file partition field id mismatch")));
			}


			/* manifests store partition field names escaped for Avro */
			if (strcmp(MakeAvroCompatibleName(internalPartitionField->field_name),
					   externalPartitionField->field_name) != 0)
			{
				ereport(ERROR,
						(errcode(ERRCODE_INTERNAL_ERROR),
						 errmsg("internal and external iceberg data file partition field name mismatch")));
			}

			/*
			 * Normalize the external value.  For type promotions (e.g.
			 * int→long, float→double) the external bytes are in the
			 * pre-promotion encoding; NormalizePartitionFieldValue widens
			 * them to the current type so we can compare byte-for-byte with
			 * the internal value.  For non-promotion cases this is an
			 * identity operation.
			 */
			unsigned char *normalizedValue = NULL;
			size_t		normalizedLen = 0;

			NormalizePartitionFieldValue(internalPartitionField->value_type,
										 (unsigned char *) externalPartitionField->value,
										 externalPartitionField->value_length,
										 &normalizedValue, &normalizedLen);

			if (internalPartitionField->value_length != normalizedLen)
			{
				ereport(ERROR,
						(errcode(ERRCODE_INTERNAL_ERROR),
						 errmsg("internal and external iceberg data file partition field value length mismatch %zu %zu for %s",
								internalPartitionField->value_length,
								normalizedLen,
								internalPartitionField->field_name)));
			}

			if (memcmp(internalPartitionField->value,
					   normalizedValue,
					   internalPartitionField->value_length) != 0)
			{
				ereport(ERROR,
						(errcode(ERRCODE_INTERNAL_ERROR),
						 errmsg("internal and external iceberg data file partition field value mismatch for %s",
								internalPartitionField->field_name)));
			}
		}
	}
}

/*
 * NormalizePartitionFieldValue deserializes an external partition field value
 * (which may be encoded in a pre-promotion type, e.g. 4-byte int) through
 * PGIcebergBinaryDeserialize (which handles widening), then re-serializes
 * using the current field type via PGIcebergBinarySerializePartitionFieldValue.
 * The result is in the current type's binary encoding so it can be compared
 * byte-for-byte with the internally-serialized partition value.
 *
 * When there is no type promotion the external bytes already match the
 * internal type, so this is an identity operation.
 */
static void
NormalizePartitionFieldValue(IcebergScalarAvroType internalType,
							 unsigned char *externalValue,
							 size_t externalLen,
							 unsigned char **normalizedValue,
							 size_t *normalizedLen)
{
	PGType		pgType;

	/*
	 * A NULL or empty external value carries no bytes to widen, e.g. a NULL
	 * partition value (NaN numerics are stored as NULL) or an empty string.
	 * There is nothing to normalize, so pass it through unchanged. This also
	 * avoids the non-NULL Assert in PGIcebergBinaryDeserialize.
	 */
	if (externalValue == NULL || externalLen == 0)
	{
		*normalizedValue = externalValue;
		*normalizedLen = externalLen;
		return;
	}

	/* Map the Avro physical+logical type to the PGType of the current schema */
	switch (internalType.physical_type)
	{
		case ICEBERG_AVRO_PHYSICAL_TYPE_INT32:
			if (internalType.logical_type == ICEBERG_AVRO_LOGICAL_TYPE_DATE)
				pgType = MakePGType(DATEOID, -1);
			else
				pgType = MakePGType(INT4OID, -1);
			break;
		case ICEBERG_AVRO_PHYSICAL_TYPE_INT64:
			if (internalType.logical_type == ICEBERG_AVRO_LOGICAL_TYPE_TIMESTAMP)
				pgType = MakePGType(TIMESTAMPTZOID, -1);
			else if (internalType.logical_type == ICEBERG_AVRO_LOGICAL_TYPE_TIME)
				pgType = MakePGType(TIMEOID, -1);
			else
				pgType = MakePGType(INT8OID, -1);
			break;
		case ICEBERG_AVRO_PHYSICAL_TYPE_FLOAT:
			pgType = MakePGType(FLOAT4OID, -1);
			break;
		case ICEBERG_AVRO_PHYSICAL_TYPE_DOUBLE:
			pgType = MakePGType(FLOAT8OID, -1);
			break;
		case ICEBERG_AVRO_PHYSICAL_TYPE_BOOL:
			pgType = MakePGType(BOOLOID, -1);
			break;
		case ICEBERG_AVRO_PHYSICAL_TYPE_STRING:
			pgType = MakePGType(TEXTOID, -1);
			break;
		case ICEBERG_AVRO_PHYSICAL_TYPE_BINARY:
			if (internalType.logical_type == ICEBERG_AVRO_LOGICAL_TYPE_UUID)
				pgType = MakePGType(UUIDOID, -1);
			else if (internalType.logical_type == ICEBERG_AVRO_LOGICAL_TYPE_DECIMAL)

				/*
				 * NUMERIC partition columns are stored with a BINARY physical
				 * type and a DECIMAL logical type (see
				 * partition_transform.c). Rebuild the NUMERIC type with the
				 * field's precision/scale so the value is deserialized as a
				 * numeric rather than raw bytea.
				 */
				pgType = MakePGType(NUMERICOID,
									make_numeric_typmod(internalType.precision,
														internalType.scale));
			else
				pgType = MakePGType(BYTEAOID, -1);
			break;
		default:
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("unexpected partition field physical type %d",
							internalType.physical_type)));
			return;				/* keep compiler happy */
	}

	bool		forAddColumn = false;
	int			subFieldIndex = 0;
	Field	   *field = PostgresTypeToIcebergField(pgType, forAddColumn,
												   &subFieldIndex);

	Datum		datum = PGIcebergBinaryDeserialize(externalValue, externalLen,
												   field, pgType);

	*normalizedValue = PGIcebergBinarySerializePartitionFieldValue(datum, field,
																   pgType,
																   normalizedLen);
}


/*
 * NormalizeColumnBound deserializes an external column bound (which may be
 * encoded in a pre-promotion type, e.g. 4-byte int) through
 * PGIcebergBinaryDeserialize (which handles widening), then re-serializes
 * using the current field type.  The result is in the current type's binary
 * encoding so it can be compared byte-for-byte with the internally-serialized
 * bound.
 *
 * Per the Iceberg spec, column metrics "must be computed using the type
 * at the time the data file is written."  After a type promotion the reader
 * must widen the value.
 * See https://iceberg.apache.org/spec/#schema-evolution
 */
static void
NormalizeColumnBound(Field * field, unsigned char *externalValue,
					 size_t externalLen, unsigned char **normalizedValue,
					 size_t *normalizedLen)
{
	/* See the matching note in NormalizePartitionFieldValue. */
	if (externalValue == NULL || externalLen == 0)
	{
		*normalizedValue = externalValue;
		*normalizedLen = externalLen;
		return;
	}

	PGType		pgType = IcebergFieldToPostgresType(field);
	Datum		datum = PGIcebergBinaryDeserialize(externalValue, externalLen,
												   field, pgType);

	*normalizedValue = PGIcebergBinarySerializeBoundValue(datum, field, pgType,
														  normalizedLen);
}


/*
 * AssertInternalAndExternalIcebergDataFileColumnStatsMatch checks if the internal and external
 * iceberg data file column stats match.
 */
static void
AssertInternalAndExternalIcebergDataFileColumnStatsMatch(List *internalColumnStatsList,
														 List *externalLowerBounds,
														 List *externalUpperBounds)
{
	if (internalColumnStatsList == NIL)
	{
		return;
	}

	int			boundsLength = list_length(internalColumnStatsList);

	/* sort them to compare the same column bounds */
	list_sort(internalColumnStatsList, DataFileColumnStatsCompare);
	list_sort(externalLowerBounds, ColumnBoundCompare);
	list_sort(externalUpperBounds, ColumnBoundCompare);

	for (int boundIdx = 0; boundIdx < boundsLength; boundIdx++)
	{
		DataFileColumnStats *internalColumnStats = list_nth(internalColumnStatsList, boundIdx);

		ColumnBound *externalLowerBound = list_nth(externalLowerBounds, boundIdx);

		ColumnBound *externalUpperBound = list_nth(externalUpperBounds, boundIdx);

		if (internalColumnStats->leafField.fieldId != externalLowerBound->column_id ||
			internalColumnStats->leafField.fieldId != externalUpperBound->column_id)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file stats column fieldId mismatch")));
		}

		size_t		internalLowerBoundLen = 0;
		unsigned char *internalLowerBound =
			SerializeColumnBoundTextForTypePromotion(pstrdup(internalColumnStats->lowerBoundText),
													 internalColumnStats->leafField.field,
													 externalLowerBound->value_length,
													 &internalLowerBoundLen);

		/*
		 * Normalize the external bound through PGIcebergBinaryDeserialize
		 * (which handles widening for type promotions like int->long,
		 * float->double) then re-serialize with the current type.  This
		 * ensures both sides use the same binary encoding for comparison.
		 */
		size_t		normalizedLowerLen = 0;
		unsigned char *normalizedLower = NULL;

		NormalizeColumnBound(internalColumnStats->leafField.field,
							 (unsigned char *) externalLowerBound->value,
							 externalLowerBound->value_length,
							 &normalizedLower, &normalizedLowerLen);

		if (internalLowerBoundLen != normalizedLowerLen ||
			memcmp(internalLowerBound, normalizedLower, internalLowerBoundLen) != 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file stats column lower bound mismatch")));
		}

		size_t		internalUpperBoundLen = 0;
		unsigned char *internalUpperBound =
			SerializeColumnBoundTextForTypePromotion(pstrdup(internalColumnStats->upperBoundText),
													 internalColumnStats->leafField.field,
													 externalUpperBound->value_length,
													 &internalUpperBoundLen);

		size_t		normalizedUpperLen = 0;
		unsigned char *normalizedUpper = NULL;

		NormalizeColumnBound(internalColumnStats->leafField.field,
							 (unsigned char *) externalUpperBound->value,
							 externalUpperBound->value_length,
							 &normalizedUpper, &normalizedUpperLen);

		if (internalUpperBoundLen != normalizedUpperLen ||
			memcmp(internalUpperBound, normalizedUpper, internalUpperBoundLen) != 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file stats column upper bound mismatch")));
		}

		if (internalColumnStats->leafField.field->type != FIELD_TYPE_SCALAR)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg data file stats column field type is not scalar")));
		}
	}
}


/*
 * SerializeColumnBoundTextForTypePromotion serializes the given column bound
 * text to Iceberg binary format, accounting for type promotions (e.g.
 * float→double, int→long).
 *
 * externalBoundLen is the byte-width of the corresponding manifest binary
 * bound.  After a type promotion the external bound retains its pre-promotion
 * width while the internal text was produced under the same pre-promotion
 * type.  Parsing the text directly as the current (wider) type gives a
 * different value than widening the original narrow binary.
 *
 * For example, text "1.1" parsed as float4 then widened to float8 gives
 *   (float8)(float4)1.1 ≈ 1.10000002
 * but parsed directly as float8 gives
 *   float8(1.1) ≈ 1.10000000000000009
 *
 * When externalBoundLen indicates a pre-promotion width we parse the text
 * through the pre-promotion type first, then widen, so the resulting binary
 * matches the widening path taken by PGIcebergBinaryDeserialize.
 */
static unsigned char *
SerializeColumnBoundTextForTypePromotion(char *columnBoundText, Field * field,
										 size_t externalBoundLen,
										 size_t *binaryLen)
{
	PGType		pgType = IcebergFieldToPostgresType(field);
	Datum		boundDatum;

	if (pgType.postgresTypeOid == FLOAT8OID &&
		externalBoundLen == sizeof(float4))
	{
		/* float → double promotion: parse text as float4, then widen */
		PGType		preType = MakePGType(FLOAT4OID, -1);
		Datum		narrowDatum = ColumnBoundDatum(columnBoundText, preType);
		float4		floatValue = DatumGetFloat4(narrowDatum);

		boundDatum = Float8GetDatum((float8) floatValue);
	}
	else if (pgType.postgresTypeOid == INT8OID &&
			 externalBoundLen == sizeof(int32))
	{
		/* int → long promotion: parse text as int4, then widen */
		PGType		preType = MakePGType(INT4OID, -1);
		Datum		narrowDatum = ColumnBoundDatum(columnBoundText, preType);
		int32		intValue = DatumGetInt32(narrowDatum);

		boundDatum = Int64GetDatum((int64) intValue);
	}
	else
	{
		/* no promotion: parse text as current type */
		boundDatum = ColumnBoundDatum(columnBoundText, pgType);
	}

	/* serialize the bound value to binary */
	unsigned char *binaryValue =
		PGIcebergBinarySerializeBoundValue(boundDatum, field, pgType, binaryLen);

	return binaryValue;
}


/*
 * AssertInternalAndExternalNullCountsMatch checks that a data file's null
 * counts in lake_table.data_file_column_stats and in its manifest entry agree:
 * a column has a count in both or in neither, and the counts are equal. A
 * count missing from one side would make pruning and other readers disagree
 * about whether the file can have NULLs.
 */
static void
AssertInternalAndExternalNullCountsMatch(const List *existingLeafFields,
										 TableDataFile * internalDataFile,
										 DataFile * externalDataFile)
{
	int			internalNullCounts = 0;
	ListCell   *statsCell = NULL;

	foreach(statsCell, internalDataFile->stats.columnStats)
	{
		DataFileColumnStats *colStats = lfirst(statsCell);
		int			fieldId = colStats->leafField.fieldId;
		ColumnStat *externalNullCount = NULL;

		for (size_t countIdx = 0; countIdx < externalDataFile->null_value_counts_length; countIdx++)
		{
			if (externalDataFile->null_value_counts[countIdx].column_id == fieldId)
			{
				externalNullCount = &externalDataFile->null_value_counts[countIdx];
				break;
			}
		}

		if (!colStats->hasNullCount)
		{
			if (externalNullCount != NULL)
				ereport(ERROR,
						(errcode(ERRCODE_INTERNAL_ERROR),
						 errmsg("external iceberg data file has a null count for field %d "
								"that the internal column stats do not have, %s",
								fieldId, internalDataFile->path)));
			continue;
		}

		internalNullCounts++;

		if (externalNullCount == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal column stats have a null count for field %d "
							"that the external iceberg data file does not have, %s",
							fieldId, internalDataFile->path)));

		if (externalNullCount->value != colStats->nullCount)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internal and external iceberg null count mismatch for field %d: "
							INT64_FORMAT " " INT64_FORMAT ", %s",
							fieldId, colStats->nullCount,
							(int64) externalNullCount->value,
							internalDataFile->path)));
	}

	/* the manifest must not have counts for live fields we have none for */
	int			externalNullCounts = 0;

	for (size_t countIdx = 0; countIdx < externalDataFile->null_value_counts_length; countIdx++)
	{
		int			fieldId = externalDataFile->null_value_counts[countIdx].column_id;

		if (FindLeafField((List *) existingLeafFields, fieldId) != NULL)
			externalNullCounts++;
	}

	if (externalNullCounts != internalNullCounts)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("internal and external iceberg null count number mismatch %d %d, %s",
						internalNullCounts, externalNullCounts,
						internalDataFile->path)));
}


/*
 * RemoveDroppedFieldBounds removes the bounds of dropped fields.
 */
static List *
RemoveDroppedFieldBounds(const List *existingLeafFields, ColumnBound * bounds, size_t boundsLen)
{
	List	   *nonDroppedBounds = NIL;

	for (size_t boundIdx = 0; boundIdx < boundsLen; boundIdx++)
	{
		ColumnBound *bound = &bounds[boundIdx];

		int			fieldId = bound->column_id;

		bool		fieldExist = false;

		ListCell   *leafFieldCell = NULL;

		foreach(leafFieldCell, existingLeafFields)
		{
			LeafField  *leafField = lfirst(leafFieldCell);

			if (leafField->fieldId == fieldId)
			{
				fieldExist = true;
				break;
			}
		}

		if (fieldExist)
		{
			nonDroppedBounds = lappend(nonDroppedBounds, bound);
		}
	}

	return nonDroppedBounds;
}


/*
 * TableDataFileCompare compares two TableDataFile by path.
 */
static int
TableDataFileCompare(const ListCell *a, const ListCell *b)
{
	TableDataFile *dataFileA = lfirst(a);
	TableDataFile *dataFileB = lfirst(b);

	return strcmp(dataFileA->path, dataFileB->path);
}


/*
 * DataFileCompare compares two DataFile by path.
 */
static int
DataFileCompare(const ListCell *a, const ListCell *b)
{
	DataFile   *dataFileA = lfirst(a);
	DataFile   *dataFileB = lfirst(b);

	return strcmp(dataFileA->file_path, dataFileB->file_path);
}

static int
PartitionFieldCompare(const ListCell *a, const ListCell *b)
{
	PartitionField *fieldA = lfirst(a);
	PartitionField *fieldB = lfirst(b);

	int32		fieldIdA = fieldA->field_id;
	int32		fieldIdB = fieldB->field_id;

	return (fieldIdA > fieldIdB) - (fieldIdA < fieldIdB);
}

static List *
PartitionArrayToList(PartitionField * fields, size_t fieldsLength)
{
	List	   *partitionFields = NIL;

	for (size_t fieldIndex = 0; fieldIndex < fieldsLength; fieldIndex++)
	{
		PartitionField *field = &fields[fieldIndex];

		partitionFields = lappend(partitionFields, field);
	}

	return partitionFields;
}


/*
 * DataFileColumnStatsCompare compares two DataFileColumnStats by fieldId.
 */
static int
DataFileColumnStatsCompare(const ListCell *a, const ListCell *b)
{
	DataFileColumnStats *columnStatsA = lfirst(a);
	DataFileColumnStats *columnStatsB = lfirst(b);

	int32		fieldIdA = columnStatsA->leafField.fieldId;
	int32		fieldIdB = columnStatsB->leafField.fieldId;

	return (fieldIdA > fieldIdB) - (fieldIdA < fieldIdB);
}


/*
 * ColumnBoundCompare compares two ColumnBound by column id (a.k.a. field id).
 */
static int
ColumnBoundCompare(const ListCell *a, const ListCell *b)
{
	ColumnBound *ca = lfirst(a);
	ColumnBound *cb = lfirst(b);

	if (ca->column_id > cb->column_id)
		return 1;
	else if (ca->column_id < cb->column_id)
		return -1;

	return 0;
}

static void
DataFileToTableScanList(List *dataFileList, List **fileScans, List **positionDeletes)
{
	*fileScans = NIL;
	*positionDeletes = NIL;

	ListCell   *dataFileCell = NULL;

	foreach(dataFileCell, dataFileList)
	{
		TableDataFile *dataFile = lfirst(dataFileCell);

		PgLakeFileScan *fileScan = palloc0(sizeof(PgLakeFileScan));

		fileScan->path = dataFile->path;
		fileScan->rowCount = dataFile->stats.rowCount;
		fileScan->deletedRowCount = dataFile->stats.deletedRowCount;

		if (dataFile->content == CONTENT_DATA)
			*fileScans = lappend(*fileScans, fileScan);
		else if (dataFile->content == CONTENT_POSITION_DELETES)
			*positionDeletes = lappend(*positionDeletes, fileScan);
		else
			elog(ERROR, "equality deletes are not yet supported");
	}

	return;
}


/*
* We mirror the data/deletion files of PG_LAKE_ICEBERG_TABLE_TYPE in
* lake_table.data_file table.
*
* This function asserts that the iceberg metadata is in sync with the
* data files in the catalog.
*
* Note that we only use this when assertions are enabled. Otherwise, we
* have to read the iceberg metadata for every scan, which is expensive.
* So, that'd defeat the purpose of using the catalog.
*/
static void
ErrorIfIcebergMetadataIsOutOfSync(Oid relationId, List *fileScans,
								  List *positionDeleteScans)
{
	/*
	 * If we ever need to use iceberg metadata for fetching data/deletion
	 * files, we should be careful about the concurrency behavior.
	 *
	 * Passing forUpdate = false ensures the same concurrency behavior as the
	 * files catalog.
	 *
	 * We are protected by the update-update command conflicts via the
	 * LockTableForUpdate().
	 *
	 * We need to be careful about the update-insert command conflicts. In
	 * such conflicts, none of them should see the concurrent command's
	 * changes. So, passing forUpdate = false is fine.
	 *
	 * All other conflicts, like TRUNCATE/DDL/VACUUM etc. are handled by the
	 * regular Postgres relation locks.
	 */
	bool		forUpdate = false;
	char	   *metadataPath = GetIcebergMetadataLocation(relationId, forUpdate);
	IcebergTableMetadata *metadata = ReadIcebergTableMetadata(metadataPath);

	List	   *icebergMetadataFileScans = NIL;
	List	   *icebergPositionDeleteFileScans = NIL;

	List	   *equalityDeleteScans = NIL;
	List	   *equalityDeleteReadGroups = NIL;

	CreateTableScanForIcebergMetadata(relationId, metadata, NIL, &icebergMetadataFileScans, &icebergPositionDeleteFileScans,
									  &equalityDeleteScans, &equalityDeleteReadGroups);

	/*
	 * This check compares files mirrored in the internal catalog. Equality
	 * deletes are supported only for external read-only tables, so their
	 * plans are not covered by this catalog comparison.
	 */
	ErrorIfScanListsAreNotEqual(icebergMetadataFileScans, fileScans, "fileScan");
	ErrorIfScanListsAreNotEqual(icebergPositionDeleteFileScans, positionDeleteScans, "posDeleteScan");
}

static int
ComparePgLakeFileScan(const ListCell *p1, const ListCell *p2)
{
	PgLakeFileScan *scan1 = (PgLakeFileScan *) lfirst(p1);
	PgLakeFileScan *scan2 = (PgLakeFileScan *) lfirst(p2);

	return strcmp(scan1->path, scan2->path);
}
static void
ErrorIfScanListsAreNotEqual(List *scanList1, List *scanList2, const char *scanType)
{
	ListCell   *scanCell1 = NULL;
	ListCell   *scanCell2 = NULL;

	if (list_length(scanList1) != list_length(scanList2))
		ereport(ERROR, (errmsg("%s: scan lists are not equal length %d:%d",
							   scanType, list_length(scanList1),
							   list_length(scanList2))));


	list_sort(scanList1, ComparePgLakeFileScan);
	list_sort(scanList2, ComparePgLakeFileScan);
	forboth(scanCell1, scanList1, scanCell2, scanList2)
	{
		PgLakeFileScan *scan1 = lfirst(scanCell1);
		PgLakeFileScan *scan2 = lfirst(scanCell2);

		if (strcmp(scan1->path, scan2->path) != 0)
			elog(ERROR, "scan paths are not equal");
		if (scan1->rowCount != scan2->rowCount)
			elog(ERROR, "%s: scan row counts are not equal: " INT64_FORMAT " != " INT64_FORMAT,
				 scanType, scan1->rowCount, scan2->rowCount);
	}
}


/*
* Only used for testing purposes, ensures that the fields ids in
* MAPPING_TABLE_NAME match the field ids in the
* iceberg metadata.
*/
static void
AssertInternalAndExternalTableSchemaMatch(Oid relationId, DataFileSchema * internalSchema)
{

	char	   *metadataPath = GetIcebergMetadataLocation(relationId, false);
	DataFileSchema *externalSchema =
		GetDataFileSchemaForExternalIcebergTable(relationId, metadataPath,
												 LowercasesColumnNames(relationId));

	if (internalSchema->nfields != externalSchema->nfields)
	{
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("internalFields %zu and externalFields %zu have different lengths",
						internalSchema->nfields, externalSchema->nfields)));
	}

	List	   *internalFields = NIL;
	List	   *externalFields = NIL;

	for (int fieldIndex = 0; fieldIndex < internalSchema->nfields; fieldIndex++)
	{
		DataFileSchemaField *internalField = &internalSchema->fields[fieldIndex];
		DataFileSchemaField *externalField = &externalSchema->fields[fieldIndex];

		internalFields = lappend(internalFields, internalField);
		externalFields = lappend(externalFields, externalField);
	}

	/* lets sort lists */
	list_sort(internalFields, FieldCompare);
	list_sort(externalFields, FieldCompare);

	ListCell   *internalFieldCell = NULL;
	ListCell   *externalFieldCell = NULL;

	forboth(internalFieldCell, internalFields, externalFieldCell, externalFields)
	{
		DataFileSchemaField *internalField = lfirst(internalFieldCell);
		DataFileSchemaField *externalField = lfirst(externalFieldCell);

		if (internalField->id != externalField->id)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internalField(%d) and externalField(%d) have different ids",
							internalField->id, externalField->id)));
		}

		if (internalField->type->type != externalField->type->type)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internalField and externalField have different types")));
		}

		/* compare field names via strcmp */
		if (strcmp(internalField->name, externalField->name) != 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internalField and externalField have different names")));
		}

		if (internalField->initialDefault != NULL &&
			strcmp(internalField->initialDefault, externalField->initialDefault) != 0)
		{
			ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
							errmsg("internalField and externalField have different initialDefault")));
		}

		if (internalField->writeDefault != NULL &&
			strcmp(internalField->writeDefault, externalField->writeDefault) != 0)

		{
			ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
							errmsg("internalField and externalField have different writeDefault %s and %s",
								   internalField->writeDefault, externalField->writeDefault)));
		}
	}
}

static int
FieldCompare(const ListCell *a, const ListCell *b)
{
	FieldStructElement *fieldA = lfirst(a);
	FieldStructElement *fieldB = lfirst(b);

	return pg_cmp_s32(fieldA->id, fieldB->id);
}


/*
 * Only used for testing purposes, ensures that the leaf fields in the internal schema
 * match the leaf fields in the external schema.
 */
static void
AssertInternalAndExternalLeafFieldsMatch(Oid relationId, List *internalLeafFields)
{
	char	   *metadataPath = GetIcebergMetadataLocation(relationId, false);
	List	   *externalLeafFields = GetLeafFieldsForExternalIcebergTable(relationId, metadataPath);

	int			internalLeafFieldsCount = list_length(internalLeafFields);
	int			externalLeafFieldsCount = list_length(externalLeafFields);

	if (internalLeafFieldsCount != externalLeafFieldsCount)
	{
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("internalLeafFields %d and externalLeafFields %d have different lengths",
						internalLeafFieldsCount, externalLeafFieldsCount)));
	}

	/* copy lists to not change the order of the actual lists */
	List	   *internalLeafFieldsCopy = list_copy(internalLeafFields);
	List	   *externalLeafFieldsCopy = list_copy(externalLeafFields);

	list_sort(internalLeafFieldsCopy, LeafFieldCompare);
	list_sort(externalLeafFieldsCopy, LeafFieldCompare);

	ListCell   *internalLeafFieldCell = NULL;
	ListCell   *externalLeafFieldCell = NULL;

	forboth(internalLeafFieldCell, internalLeafFieldsCopy, externalLeafFieldCell, externalLeafFieldsCopy)
	{
		LeafField  *internalLeafField = lfirst(internalLeafFieldCell);
		LeafField  *externalLeafField = lfirst(externalLeafFieldCell);

		if (internalLeafField->fieldId != externalLeafField->fieldId)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internalLeafField(%d) and externalLeafField(%d) have different ids",
							internalLeafField->fieldId, externalLeafField->fieldId)));
		}

		if (internalLeafField->field->type != externalLeafField->field->type)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internalLeafField and externalLeafField have different types")));
		}

		if (internalLeafField->field->type != FIELD_TYPE_SCALAR)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internalLeafField and externalLeafField are not scalar")));
		}

		const char *internalFieldTypeName = internalLeafField->field->field.scalar.typeName;

		const char *externalFieldTypeName = externalLeafField->field->field.scalar.typeName;

		if (strcmp(internalFieldTypeName, externalFieldTypeName) != 0)
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("internalLeafField and externalLeafField have different types")));
		}

		if (strcmp(internalLeafField->duckTypeName,
				   externalLeafField->duckTypeName) != 0)
		{
			ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
							errmsg("internalLeafField and externalLeafField have different duck types")));
		}
	}
}



#endif

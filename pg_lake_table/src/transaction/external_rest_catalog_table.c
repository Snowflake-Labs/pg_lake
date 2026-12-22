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
 * Writes to unmanaged REST catalog tables (managed='false').
 *
 * This is pg_lake as one of several Iceberg writers of a table. The REST
 * catalog is the only place the table's state lives, so a write is a commit
 * of a child of the snapshot the transaction read, nothing more. Statements
 * write their data files as usual, and the file writers hand us the
 * TableMetadataOperations they produced. We keep those until pre-commit, and
 * scans in the transaction apply them to the snapshot it read, which the
 * external catalog cache holds for the whole transaction. Nothing goes into
 * lake_table.files, the stats and partition catalogs, or the in-progress
 * files.
 *
 * At pre-commit we apply the operations to that snapshot, write the
 * manifests and manifest list, and send one transactions/commit for every
 * external table the transaction wrote. It requires that each table still
 * has the UUID, main branch snapshot, schema and partition spec we read. If
 * another engine changed the table in between, the catalog answers 409 and
 * the PostgreSQL transaction aborts.
 *
 * The catalog commit makes the changes visible on its own, before the
 * PostgreSQL commit, so a transaction that writes external tables cannot
 * also write tables that commit through PostgreSQL.
 *
 * Left out for now:
 * - Orphan files. Files of a commit the catalog rejected, or of a statement
 *   that failed, stay in object storage. Cleaning them up means listing the
 *   table location and keeping what a retained snapshot references.
 * - Snapshot expiration and compaction, which VACUUM skips for these tables.
 * - Partition fields with a void transform or a source that is not a
 *   top-level column, which we cannot compute or summarize.
 * - Schema changes and row_ids.
 * - Partitioning or a location for a table created from pg_lake, and making
 *   that create atomic: the catalog has the table as soon as CREATE asks for
 *   it, so a later error in the same statement leaves it there.
 * - Copy-on-write deletes, since the rewrite would have to apply position
 *   deletes other engines added. Deletes are merge-on-read.
 * - Retrying a 409 or a 5xx with an unknown outcome. Both raise an error.
 */
#include "postgres.h"

#include "access/xact.h"
#include "catalog/dependency.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "commands/extension.h"
#include "foreign/foreign.h"
#include "nodes/parsenodes.h"
#include "utils/builtins.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/syscache.h"

#include "pg_extension_base/pg_compat.h"
#include "pg_lake/cleanup/in_progress_files.h"
#include "pg_lake/data_file/data_files.h"
#include "pg_lake/fdw/partition_transform.h"
#include "pg_lake/fdw/schema_operations/register_field_ids.h"
#include "pg_lake/fdw/snapshot.h"
#include "pg_lake/iceberg/iceberg_field.h"
#include "pg_lake/iceberg/api.h"
#include "pg_lake/iceberg/api/table_schema.h"
#include "pg_lake/iceberg/catalog.h"
#include "pg_lake/iceberg/metadata_operations.h"
#include "pg_lake/json/json_utils.h"
#include "pg_lake/parquet/field.h"
#include "pg_lake/parsetree/options.h"
#include "pg_lake/permissions/roles.h"
#include "pg_lake/iceberg/partitioning/partition.h"
#include "pg_lake/iceberg/partitioning/spec_generation.h"
#include "pg_lake/rest_catalog/rest_catalog.h"
#include "pg_lake/storage/storage_credentials.h"
#include "pg_lake/transaction/external_rest_catalog_table.h"
#include "pg_lake/util/catalog_type.h"
#include "pg_lake/util/injection_points.h"
#include "pg_lake/util/rel_utils.h"
#include "pg_lake/util/s3_writer_utils.h"
#include "pg_lake/util/url_encode.h"


/*
 * The data file operations one statement made to an external table, kept
 * until the commit applies them to the snapshot the transaction read.
 */
typedef struct ExternalTableChange
{
	Oid			relationId;

	/* the (sub)transaction that made the change, for savepoint rollback */
	SubTransactionId subXactId;

	/* TableMetadataOperation, in TopTransactionContext */
	List	   *operations;
}			ExternalTableChange;

/* list of ExternalTableChange in the order they were made */
static List *ExternalTableChanges = NIL;

/* whether the transaction writes external tables, set before any file */
static bool XactWritesExternalTables = false;

/* the REST catalog the transaction commits to, see ErrorIfOtherCatalog */
static Oid	XactCatalogServerId = InvalidOid;
static char *XactCatalogName = NULL;

/* external tables the transaction writes, see ErrorIfOtherRelationForCatalogTable */
static List *XactExternalTableIds = NIL;

/*
 * Relations the transaction wrote to, and the first command that changed the
 * PostgreSQL catalogs, checked once it writes an external table. Not undone
 * by ROLLBACK TO SAVEPOINT.
 */
static List *XactWrittenRelationIds = NIL;
static const char *XactPostgresDDLCommand = NULL;

/* a data file of the snapshot of an external table, by path */
typedef struct ExternalTableFile
{
	char		path[MAXPGPATH];
	int32		partitionSpecId;
	Partition  *partition;
}			ExternalTableFile;

/* the data files of the snapshot of an external table the transaction reads */
typedef struct ExternalTableFiles
{
	Oid			relationId;
	HTAB	   *dataFiles;
}			ExternalTableFiles;

/* list of ExternalTableFiles, in TopTransactionContext */
static List *ExternalTableFileLists = NIL;

/* entry of a hash keyed by file path */
typedef struct PathHashEntry
{
	char		path[MAXPGPATH];

	/* for a deletion file, the data file it deletes from */
	const char *deletedFrom;
}			PathHashEntry;

static IcebergTableMetadata * ReadExternalTableMetadata(Oid relationId);
static void ErrorIfUnsupportedPartitioning(Oid relationId,
										   IcebergTableMetadata * metadata);
static struct ExternalTableFiles *GetExternalTableFiles(Oid relationId);
static void ErrorIfOtherCatalog(Oid relationId);
static void ErrorIfOtherTableForSingleTableCommit(Oid relationId);
static void ErrorIfOtherRelationForCatalogTable(Oid relationId);
static void ErrorIfUnsupportedWriteSchema(Oid relationId, IcebergTableMetadata * metadata);
static void ErrorIfUnsupportedWriteField(Oid relationId, const char *name, Field * field);
static bool IsPostgresTableWrite(Oid relationId);
static void ErrorIfXactWrotePostgresTables(Oid relationId);
static TableMetadataOperation * CopyExternalTableOperation(TableMetadataOperation * operation,
														   HTAB *deletedFromPaths);
static HTAB *CreatePathHash(Size entrySize);
static void ErrorIfPathTooLong(const char *path);
static List *UsedPartitionSpecs(IcebergTableMetadata * metadata);
static List *UsedPartitionTransformList(Oid relationId,
										IcebergTableMetadata * metadata);
static char *TableChangeJson(Oid relationId, IcebergTableMetadata * metadata,
							 List *updates);


/*
 * IsWritableExternalRestCatalogTable returns whether the relation is a REST
 * catalog table with managed='false'.
 */
bool
IsWritableExternalRestCatalogTable(Oid relationId)
{
	return IsPgLakeIcebergForeignTableById(relationId) &&
		GetIcebergCatalogType(relationId) == REST_CATALOG_EXTERNAL_READ_WRITE;
}


/*
 * CreateExternalRestCatalogTableInCatalog creates the catalog table of a new
 * external table whose columns the user gave, when the catalog does not have
 * it yet. Field ids are assigned for the request only; the catalog may assign
 * its own, and we read them back from it like for any attached table.
 */
void
CreateExternalRestCatalogTableInCatalog(Oid relationId, List *tableElements)
{
	if (IsTransactionBlock())
		ereport(ERROR,
				(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
				 errmsg("cannot create unmanaged REST catalog table \"%s\" in a transaction block",
						get_rel_name(relationId)),
				 errdetail("The REST catalog creates the table on its own, "
						   "so it cannot be part of a larger transaction.")));

	List	   *columnDefs = NIL;

	/* table constraints are PostgreSQL's alone */
	ListCell   *elementCell = NULL;

	foreach(elementCell, tableElements)
	{
		if (IsA(lfirst(elementCell), ColumnDef))
			columnDefs = lappend(columnDefs, lfirst(elementCell));
	}

	bool		forAddColumn = false;
	List	   *columnMappings =
		CreatePostgresColumnMappingsForColumnDefs(relationId, columnDefs, forAddColumn);

	DataFileSchema *schema = palloc0(sizeof(DataFileSchema));

	schema->fields = palloc0(sizeof(DataFileSchemaField) * list_length(columnMappings));

	foreach_ptr(PostgresColumnMapping, columnMapping, columnMappings)
	{
		/*
		 * Every read compares the columns to the catalog's schema, so a type
		 * that comes back from Iceberg as another one would make the new
		 * table unreadable.
		 */
		PGType		icebergType = IcebergFieldToPostgresType(columnMapping->field->type);

		if (!TypesAreCompatible(columnMapping->pgType, icebergType))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("column \"%s\" of type %s is stored in Iceberg as %s",
							columnMapping->attname,
							format_type_with_typemod(columnMapping->pgType.postgresTypeOid,
													 columnMapping->pgType.postgresTypeMod),
							format_type_with_typemod(icebergType.postgresTypeOid,
													 icebergType.postgresTypeMod)),
					 errhint("Use type %s for an unmanaged REST catalog table.",
							 format_type_with_typemod(icebergType.postgresTypeOid,
													  icebergType.postgresTypeMod))));

		schema->fields[schema->nfields++] = *columnMapping->field;
	}

	RestCatalogOptions *opts = GetRestCatalogOptionsForRelation(relationId);

	(void) RegisterNamespaceToRestCatalog(opts, GetRestCatalogName(relationId),
										  GetRestCatalogNamespace(relationId));

	const char *requestedLocation = NULL;
	bool		stageCreate = false;

	(void) CreateRestCatalogIcebergTable(relationId, schema, requestedLocation,
										 stageCreate);
}


/*
 * PrepareExternalRestCatalogTableWrite checks that a statement may write the
 * external table, before it writes any file.  writesData is false for DELETE
 * and TRUNCATE, which write no column values.
 */
void
PrepareExternalRestCatalogTableWrite(Oid relationId, bool writesData)
{
	ForeignTable *foreignTable = GetForeignTable(relationId);

	if (GetBoolOption(foreignTable->options, "row_ids", false))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("row_ids are not supported on unmanaged REST catalog tables")));

	IcebergTableMetadata *metadata = ReadExternalTableMetadata(relationId);

	/*
	 * v3 snapshots need row lineage fields, and v3 does not allow new
	 * position delete files, neither of which we write.
	 */
	if (metadata->format_version != 2)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("writing to unmanaged REST catalog table \"%s\" with Iceberg format "
						"version %d is not supported", get_rel_name(relationId),
						metadata->format_version),
				 errdetail("Only format version 2 tables can be written.")));

	/* as a scan would, so that we write the files with the right field ids */
	ErrorIfSchemasDoNotMatch(relationId, metadata);
	if (writesData)
		ErrorIfUnsupportedWriteSchema(relationId, metadata);
	ErrorIfUnsupportedPartitioning(relationId, metadata);

	ErrorIfOtherCatalog(relationId);
	ErrorIfOtherTableForSingleTableCommit(relationId);
	ErrorIfOtherRelationForCatalogTable(relationId);
	ErrorIfPgLakeManagesCatalogTable(relationId);

	/* the catalog chooses where the data files go */
	ValidateStorageURL(metadata->location);
	ErrorIfURLLeavesObjectStorage(metadata->location, NULL);

	/*
	 * The files the statement writes go to the table's storage with the
	 * credentials the catalog vends for it, if it vends any, like the files a
	 * scan reads.
	 */
	EnsureStorageCredentialsForRelation(relationId);

	if (!XactWritesExternalTables)
	{
		ErrorIfXactWrotePostgresTables(relationId);

		/*
		 * The files the transaction writes are live as soon as the catalog
		 * accepts the commit, whatever happens to the transaction after that,
		 * so VACUUM must not take them for files of an aborted transaction.
		 */
		SkipInProgressFileRecords();

		XactWritesExternalTables = true;
	}
}


/*
 * RecordExternalRestCatalogTableChanges keeps the data file operations a
 * statement produced for an external table until the commit.
 */
void
RecordExternalRestCatalogTableChanges(Oid relationId, List *metadataOperations)
{
	/* the data file each new deletion file deletes from */
	HTAB	   *deletedFromPaths = CreatePathHash(sizeof(PathHashEntry));

	foreach_ptr(TableMetadataOperation, mapping, metadataOperations)
	{
		if (mapping->type != DATA_FILE_ADD_DELETE_MAPPING)
			continue;

		ErrorIfPathTooLong(mapping->path);

		PathHashEntry *entry = hash_search(deletedFromPaths, mapping->path, HASH_ENTER, NULL);

		entry->deletedFrom = mapping->deletedFrom;
	}

	List	   *operations = NIL;
	MemoryContext oldContext = MemoryContextSwitchTo(TopTransactionContext);

	foreach_ptr(TableMetadataOperation, operation, metadataOperations)
	{
		if (operation->path != NULL)
			ErrorIfPathTooLong(operation->path);

		TableMetadataOperation *copy =
			CopyExternalTableOperation(operation, deletedFromPaths);

		if (copy != NULL)
			operations = lappend(operations, copy);
	}

	if (operations != NIL)
	{
		ExternalTableChange *change = palloc0(sizeof(ExternalTableChange));

		change->relationId = relationId;
		change->subXactId = GetCurrentSubTransactionId();
		change->operations = operations;

		ExternalTableChanges = lappend(ExternalTableChanges, change);
	}

	MemoryContextSwitchTo(oldContext);
}


/*
 * CopyExternalTableOperation copies an operation that changes the files of an
 * external table into the current memory context, or returns NULL for one
 * that only concerns our own catalogs.
 */
static TableMetadataOperation *
CopyExternalTableOperation(TableMetadataOperation * operation, HTAB *deletedFromPaths)
{
	switch (operation->type)
	{
		case DATA_FILE_ADD:
			{
				TableMetadataOperation *copy =
					AddDataFileOperation(pstrdup(operation->path), operation->content,
										 DeepCopyDataFileStats(&operation->dataFileStats),
										 operation->partition != NULL ?
										 CopyPartition(operation->partition) : NULL,
										 operation->partitionSpecId);

				/* for forgetting a deletion file along with its data file */
				PathHashEntry *mapping =
					hash_search(deletedFromPaths, operation->path, HASH_FIND, NULL);

				if (mapping != NULL)
					copy->deletedFrom = pstrdup(mapping->deletedFrom);

				return copy;
			}

		case DATA_FILE_REMOVE:
			return RemoveDataFileOperation(pstrdup(operation->path));

		case DATA_FILE_REMOVE_ALL:
			{
				TableMetadataOperation *copy = palloc0(sizeof(TableMetadataOperation));

				copy->type = DATA_FILE_REMOVE_ALL;
				return copy;
			}

			/* bookkeeping of our own catalogs */
		case DATA_FILE_ADD_DELETE_MAPPING:
		case DATA_FILE_UPDATE_DELETED_ROW_COUNT:
		case DATA_FILE_DROP_TABLE:
			return NULL;

		default:
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("only data changes can be made to an unmanaged REST catalog table")));
	}
}


/*
 * GetPendingExternalTableOperations returns the changes the transaction made
 * to the files of an external table so far, relative to the snapshot it read:
 * removing all files, removing files of that snapshot, and adding files.
 * Files the transaction added and removed again are left out, along with the
 * deletion files for removed files.
 */
List *
GetPendingExternalTableOperations(Oid relationId)
{
	TableMetadataOperation *removeAllOperation = NULL;
	List	   *operations = NIL;

	/* only the operations after the last TRUNCATE matter */
	foreach_ptr(ExternalTableChange, change, ExternalTableChanges)
	{
		if (change->relationId != relationId)
			continue;

		foreach_ptr(TableMetadataOperation, operation, change->operations)
		{
			if (operation->type == DATA_FILE_REMOVE_ALL)
			{
				removeAllOperation = operation;
				operations = NIL;
			}
			else
				operations = lappend(operations, operation);
		}
	}

	List	   *pendingOperations =
		removeAllOperation != NULL ? list_make1(removeAllOperation) : NIL;

	if (operations == NIL)
		return pendingOperations;

	HTAB	   *addedPaths = CreatePathHash(sizeof(PathHashEntry));
	HTAB	   *removedPaths = CreatePathHash(sizeof(PathHashEntry));

	foreach_ptr(TableMetadataOperation, operation, operations)
	{
		if (operation->type == DATA_FILE_ADD && operation->content == CONTENT_DATA)
			hash_search(addedPaths, operation->path, HASH_ENTER, NULL);
		else if (operation->type == DATA_FILE_REMOVE)
			hash_search(removedPaths, operation->path, HASH_ENTER, NULL);
	}

	foreach_ptr(TableMetadataOperation, operation, operations)
	{
		bool		keep = false;

		/* a file the transaction added never reaches the catalog */
		if (operation->type == DATA_FILE_REMOVE)
			keep = !hash_search(addedPaths, operation->path, HASH_FIND, NULL);
		else if (operation->content == CONTENT_DATA)
			keep = !hash_search(removedPaths, operation->path, HASH_FIND, NULL);
		else
			keep = operation->deletedFrom == NULL ||
				!hash_search(removedPaths, operation->deletedFrom, HASH_FIND, NULL);

		if (keep)
			pendingOperations = lappend(pendingOperations, operation);
	}

	return pendingOperations;
}


/*
 * ErrorIfPathTooLong errors for a path the path hash would cut short.
 */
static void
ErrorIfPathTooLong(const char *path)
{
	if (strlen(path) >= MAXPGPATH)
		ereport(ERROR,
				(errcode(ERRCODE_NAME_TOO_LONG),
				 errmsg("file path of unmanaged REST catalog table is too long: %s", path)));
}


/*
 * CreatePathHash creates a hash keyed by file path in the current memory
 * context.
 */
static HTAB *
CreatePathHash(Size entrySize)
{
	HASHCTL		hashInfo = {0};

	hashInfo.keysize = MAXPGPATH;
	hashInfo.entrysize = entrySize;
	hashInfo.hcxt = CurrentMemoryContext;

	return hash_create("external table file paths", 32, &hashInfo,
					   HASH_ELEM | HASH_STRINGS | HASH_CONTEXT);
}


/*
 * CommitExternalRestCatalogTableChanges sends the commit of the external
 * tables the transaction wrote to their REST catalog, at pre-commit. An error
 * aborts the transaction.
 */
void
CommitExternalRestCatalogTableChanges(void)
{
	List	   *relationIds = NIL;

	foreach_ptr(ExternalTableChange, change, ExternalTableChanges)
		relationIds = list_append_unique_oid(relationIds, change->relationId);

	List	   *tableChanges = NIL;
	Oid			firstRelationId = InvalidOid;

	foreach_oid(relationId, relationIds)
	{
		/* dropped later in the transaction */
		if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relationId)))
			continue;

		/*
		 * The commit reads manifests and uploads the transaction's files,
		 * also those it removed again, so it needs the vended credentials,
		 * which may have expired since the statements ran.
		 */
		EnsureStorageCredentialsForRelation(relationId);

		List	   *pendingOperations = GetPendingExternalTableOperations(relationId);

		if (pendingOperations == NIL)
			continue;

		/* the snapshot the transaction read and wrote its files for */
		IcebergTableMetadata *metadata = ReadExternalTableMetadata(relationId);

		ErrorIfUnsupportedPartitioning(relationId, metadata);

		List	   *updates =
			BuildSnapshotOnExternalTableMetadata(relationId, metadata, pendingOperations,
												 UsedPartitionTransformList(relationId, metadata));

		if (updates == NIL)
			continue;

		if (!OidIsValid(firstRelationId))
			firstRelationId = relationId;

		tableChanges = lappend(tableChanges, TableChangeJson(relationId, metadata, updates));
	}

	/* whatever the catalog answers, there is nothing left to send */
	ExternalTableChanges = NIL;

	if (tableChanges == NIL)
		return;

	/* the manifests have to be in object storage before the catalog commits */
	FinishAllUploads();

	RestCatalogOptions *opts = GetRestCatalogOptionsForRelation(firstRelationId);
	char	   *url = NULL;
	char	   *body = NULL;

	if (opts->multiTableCommit)
	{
		StringInfo	batch = makeStringInfo();

		appendStringInfoString(batch, "{\"table-changes\":[");

		foreach_ptr(char, tableChange, tableChanges)
		{
			if (tableChange != linitial(tableChanges))
				appendStringInfoChar(batch, ',');

			appendStringInfoString(batch, tableChange);
		}

		appendStringInfoString(batch, "]}");

		url = psprintf(REST_CATALOG_TRANSACTION_COMMIT, opts->baseUri,
					   URLEncodePrefix(XactCatalogName));
		body = batch->data;
	}
	else
	{
		/* ErrorIfOtherTableForSingleTableCommit allows only one table */
		if (list_length(tableChanges) > 1)
			elog(ERROR, "cannot commit %d tables to a catalog without multi-table "
				 "commits", list_length(tableChanges));

		/* a table change is also the body of a commit to the table itself */
		url = psprintf(REST_CATALOG_TABLE, opts->baseUri,
					   URLEncodePrefix(XactCatalogName),
					   URLEncodePath(GetRestCatalogNamespace(firstRelationId)),
					   URLEncodePath(GetRestCatalogTableName(firstRelationId)));
		body = linitial(tableChanges);
	}

	char	   *tableName = get_rel_name(firstRelationId);
	bool		multipleTables = list_length(tableChanges) > 1;

	INJECTION_POINT_COMPAT("before-external-rest-catalog-commit");

	HttpResult	httpResult =
		SendNonIdempotentRequestToRestCatalog(opts, REST_CATALOG_OP_PUBLISH_COMMIT, HTTP_POST,
											  url, body, PostHeadersWithAuth(opts));

	/* Polaris and Nessie answer 204, Lakekeeper 200 */
	if (httpResult.status == 200 || httpResult.status == 204)
	{
		INJECTION_POINT_COMPAT("after-external-rest-catalog-commit");
		return;
	}

	if (httpResult.status == 409)
		ereport(ERROR,
				(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
				 multipleTables ?
				 errmsg("could not commit to unmanaged REST catalog tables due to a "
						"concurrent change") :
				 errmsg("could not commit to unmanaged REST catalog table \"%s\" due to "
						"a concurrent change", tableName),
				 errdetail("Another writer changed the table after this transaction read it."),
				 errhint("Retry the transaction.")));

	/* the catalog may have applied it, so a blind retry could apply it twice */
	if (httpResult.status == 0 || httpResult.status >= 500)
	{
		ReportHTTPError(httpResult, WARNING, REST_CATALOG_OP_PUBLISH_COMMIT,
						XactCatalogName, NULL, NULL);

		ereport(ERROR,
				(errcode(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
				 multipleTables ?
				 errmsg("the commit to unmanaged REST catalog tables may or may not "
						"have been applied") :
				 errmsg("the commit to unmanaged REST catalog table \"%s\" may or may "
						"not have been applied", tableName),
				 errdetail("The REST catalog did not confirm or reject the commit."),
				 errhint("Check the current snapshot of the table in the catalog "
						 "before running the transaction again.")));
	}

	ReportHTTPError(httpResult, ERROR, REST_CATALOG_OP_PUBLISH_COMMIT,
					XactCatalogName, NULL, NULL);
}


/*
 * ResetExternalRestCatalogTableChanges forgets the external table changes and
 * writes of a transaction that ended, whose lists went with
 * TopTransactionContext.
 */
void
ResetExternalRestCatalogTableChanges(void)
{
	ExternalTableChanges = NIL;
	XactWritesExternalTables = false;
	XactCatalogServerId = InvalidOid;
	XactCatalogName = NULL;
	XactExternalTableIds = NIL;
	XactWrittenRelationIds = NIL;
	XactPostgresDDLCommand = NULL;
	ExternalTableFileLists = NIL;
}


/*
 * ErrorIfPrepareWithExternalTableChanges errors for PREPARE TRANSACTION in a
 * transaction that wrote external tables, whose commit the catalog decides.
 */
void
ErrorIfPrepareWithExternalTableChanges(void)
{
	if (XactWritesExternalTables)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot prepare a transaction that modified unmanaged REST "
						"catalog tables")));
}


/*
 * ErrorIfDropWithExternalTableChanges errors if the transaction drops an
 * external table it changed, whose changes would silently go nowhere.
 */
void
ErrorIfDropWithExternalTableChanges(Oid relationId)
{
	foreach_ptr(ExternalTableChange, change, ExternalTableChanges)
	{
		if (change->relationId != relationId)
			continue;

		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_IN_USE),
				 errmsg("cannot drop unmanaged REST catalog table \"%s\" in a transaction "
						"that modified it", get_rel_name(relationId)),
				 errdetail("The changes are committed to the REST catalog at the end of "
						   "the transaction, which needs the table."),
				 errhint("Drop the table in a separate transaction.")));
	}
}


/*
 * ErrorIfAlterWithExternalTableChanges errors if the transaction changes the
 * options of an external table it changed, whose changes would go to
 * whatever catalog table the options point to at commit.
 */
void
ErrorIfAlterWithExternalTableChanges(Oid relationId)
{
	foreach_ptr(ExternalTableChange, change, ExternalTableChanges)
	{
		if (change->relationId != relationId)
			continue;

		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_IN_USE),
				 errmsg("cannot alter unmanaged REST catalog table \"%s\" in a transaction "
						"that modified it", get_rel_name(relationId)),
				 errhint("Alter the table in a separate transaction.")));
	}
}


/*
 * ExternalRestCatalogTableSubXactCallback forgets the changes of a rolled
 * back savepoint, and hands those of a released one to its parent.
 */
void
ExternalRestCatalogTableSubXactCallback(SubXactEvent event, SubTransactionId mySubid,
										SubTransactionId parentSubid, void *arg)
{
	ListCell   *changeCell = NULL;

	if (event == SUBXACT_EVENT_ABORT_SUB)
	{
		foreach(changeCell, ExternalTableChanges)
		{
			ExternalTableChange *change = lfirst(changeCell);

			if (change->subXactId == mySubid)
				ExternalTableChanges = foreach_delete_current(ExternalTableChanges, changeCell);
		}
	}
	else if (event == SUBXACT_EVENT_COMMIT_SUB)
	{
		foreach_ptr(ExternalTableChange, change, ExternalTableChanges)
		{
			if (change->subXactId == mySubid)
				change->subXactId = parentSubid;
		}
	}
}


/*
 * RecordTableWriteInTx records that the transaction writes to a relation, and
 * errors if it also writes external tables and the relation commits through
 * PostgreSQL. The PostgreSQL commit happens after the catalog commit, and if
 * it failed the two would disagree.
 */
void
RecordTableWriteInTx(Oid relationId)
{
	if (XactWritesExternalTables)
	{
		if (IsPostgresTableWrite(relationId))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot write to table \"%s\" in a transaction that modifies "
							"unmanaged REST catalog tables", get_rel_name(relationId)),
					 errdetail("The REST catalog commits the changes to unmanaged tables, so "
							   "the transaction cannot include writes that commit through "
							   "PostgreSQL."),
					 errhint("Write to the table in a separate transaction.")));
		return;
	}

	if (list_member_oid(XactWrittenRelationIds, relationId))
		return;

	MemoryContext oldContext = MemoryContextSwitchTo(TopTransactionContext);

	XactWrittenRelationIds = lappend_oid(XactWrittenRelationIds, relationId);
	MemoryContextSwitchTo(oldContext);
}


/*
 * RecordPostgresDDLInTx records that the transaction ran a command that
 * changes the PostgreSQL catalogs, and errors if it also writes external
 * tables, for the same reason as RecordTableWriteInTx.
 */
void
RecordPostgresDDLInTx(const char *commandName)
{
	if (XactWritesExternalTables)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot run %s in a transaction that modifies unmanaged REST "
						"catalog tables", commandName),
				 errdetail("The REST catalog commits the changes to unmanaged tables, so "
						   "the transaction cannot include changes that commit through "
						   "PostgreSQL."),
				 errhint("Run %s in a separate transaction.", commandName)));

	if (XactPostgresDDLCommand == NULL)
		XactPostgresDDLCommand = commandName;
}


/*
 * IsPostgresTableWrite returns whether a write to the given relation commits
 * through PostgreSQL, as opposed to through the REST catalog.
 */
static bool
IsPostgresTableWrite(Oid relationId)
{
	if (IsWritableExternalRestCatalogTable(relationId))
		return false;

	/* temporary tables do not outlive the session */
	if (get_rel_persistence(relationId) == RELPERSISTENCE_TEMP)
		return false;

	/* bookkeeping of pg_lake itself, but not of other extensions */
	Oid			extensionId = getExtensionOfObject(RelationRelationId, relationId);

	if (OidIsValid(extensionId))
	{
		char	   *extensionName = get_extension_name(extensionId);

		if (extensionName != NULL &&
			(strncmp(extensionName, "pg_lake", strlen("pg_lake")) == 0 ||
			 strcmp(extensionName, "pg_extension_base") == 0))
			return false;
	}

	return true;
}


/*
 * ErrorIfXactWrotePostgresTables errors if the transaction already wrote to
 * a table that commits through PostgreSQL, now that it writes external table
 * relationId.
 */
static void
ErrorIfXactWrotePostgresTables(Oid relationId)
{
	if (XactPostgresDDLCommand != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot modify unmanaged REST catalog table \"%s\" after running %s "
						"in the same transaction",
						get_rel_name(relationId), XactPostgresDDLCommand),
				 errdetail("The REST catalog commits the changes to unmanaged tables, so "
						   "the transaction cannot include changes that commit through "
						   "PostgreSQL."),
				 errhint("Run %s in a separate transaction.", XactPostgresDDLCommand)));

	foreach_oid(writtenRelationId, XactWrittenRelationIds)
	{
		/* dropped again later in the transaction */
		if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(writtenRelationId)))
			continue;

		if (!IsPostgresTableWrite(writtenRelationId))
			continue;

		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot modify unmanaged REST catalog table \"%s\" after writing to "
						"table \"%s\" in the same transaction",
						get_rel_name(relationId), get_rel_name(writtenRelationId)),
				 errdetail("The REST catalog commits the changes to unmanaged tables, so "
						   "the transaction cannot include writes that commit through "
						   "PostgreSQL."),
				 errhint("Write to the table in a separate transaction.")));
	}
}


/*
 * ErrorIfOtherCatalog errors if the transaction already writes external
 * tables of another REST catalog. One transactions/commit request goes to one
 * catalog.
 */
static void
ErrorIfOtherCatalog(Oid relationId)
{
	Oid			serverId = GetRestCatalogOptionsForRelation(relationId)->serverOid;
	char	   *catalogName = GetRestCatalogName(relationId);

	if (!OidIsValid(XactCatalogServerId))
	{
		XactCatalogServerId = serverId;
		XactCatalogName = MemoryContextStrdup(TopTransactionContext, catalogName);
		return;
	}

	if (serverId != XactCatalogServerId || strcmp(catalogName, XactCatalogName) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot modify unmanaged REST catalog tables of different catalogs "
						"in one transaction"),
				 errdetail("The transaction modifies tables of catalog \"%s\" of server "
						   "\"%s\", and table \"%s\" is in catalog \"%s\" of server \"%s\".",
						   XactCatalogName, GetForeignServer(XactCatalogServerId)->servername,
						   get_rel_name(relationId), catalogName,
						   GetForeignServer(serverId)->servername)));
}


/*
 * ErrorIfOtherTableForSingleTableCommit errors if the transaction already
 * writes another external table and its catalog has no multi-table commit.
 * The tables would be committed one request at a time, and a failure in
 * between would leave some of them committed.
 *
 * XactExternalTableIds is filled when a statement starts writing a table,
 * so this also catches a second table of the same statement.  It is not
 * undone by ROLLBACK TO SAVEPOINT, which keeps the check conservative.
 */
static void
ErrorIfOtherTableForSingleTableCommit(Oid relationId)
{
	Oid			otherRelationId = InvalidOid;

	foreach_oid(xactRelationId, XactExternalTableIds)
	{
		if (xactRelationId != relationId)
		{
			otherRelationId = xactRelationId;
			break;
		}
	}

	if (!OidIsValid(otherRelationId))
		return;

	RestCatalogOptions *opts = GetRestCatalogOptionsForRelation(relationId);

	if (opts->multiTableCommit)
		return;

	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("cannot modify unmanaged REST catalog tables \"%s\" and \"%s\" "
					"in one transaction", get_rel_name(otherRelationId),
					get_rel_name(relationId)),
			 errdetail("Catalog \"%s\" commits one table per transaction.",
					   opts->catalog),
			 errhint("Modify each table in a separate transaction.")));
}


/*
 * ErrorIfOtherRelationForCatalogTable errors if the transaction already
 * writes another relation attached to the same catalog table. Both commits
 * would build on the snapshot the transaction read, so the second would
 * always conflict with the first.
 */
static void
ErrorIfOtherRelationForCatalogTable(Oid relationId)
{
	if (list_member_oid(XactExternalTableIds, relationId))
		return;

	char	   *namespaceName = GetRestCatalogNamespace(relationId);
	char	   *tableName = GetRestCatalogTableName(relationId);

	foreach_oid(otherRelationId, XactExternalTableIds)
	{
		if (strcmp(GetRestCatalogNamespace(otherRelationId), namespaceName) == 0 &&
			strcmp(GetRestCatalogTableName(otherRelationId), tableName) == 0)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("cannot modify unmanaged REST catalog tables \"%s\" and \"%s\" "
							"in one transaction", get_rel_name(otherRelationId),
							get_rel_name(relationId)),
					 errdetail("Both are attached to catalog table %s.%s.",
							   namespaceName, tableName)));
	}

	MemoryContext oldContext = MemoryContextSwitchTo(TopTransactionContext);

	XactExternalTableIds = lappend_oid(XactExternalTableIds, relationId);
	MemoryContextSwitchTo(oldContext);
}


/*
 * ErrorIfPgLakeManagesCatalogTable errors if the catalog table of an
 * external table belongs to a writable REST catalog table of this database.
 * pg_lake keeps the files of that table in its own catalogs, which a commit
 * through the external table would leave behind, and writing it that way
 * would skip the privileges on it.
 */
void
ErrorIfPgLakeManagesCatalogTable(Oid relationId)
{
	char	   *namespaceName = GetRestCatalogNamespace(relationId);
	char	   *tableName = GetRestCatalogTableName(relationId);

	/* writable REST catalog tables use their schema and table name */
	Oid			namespaceId = get_namespace_oid(namespaceName, true);

	if (!OidIsValid(namespaceId))
		return;

	Oid			internalRelationId = get_relname_relid(tableName, namespaceId);

	if (!OidIsValid(internalRelationId) ||
		!IsPgLakeIcebergForeignTableById(internalRelationId) ||
		GetIcebergCatalogType(internalRelationId) != REST_CATALOG_READ_WRITE)
		return;

	if (strcmp(GetRestCatalogName(internalRelationId), GetRestCatalogName(relationId)) != 0 ||
		strcmp(GetRestCatalogOptionsForRelation(internalRelationId)->baseUri,
			   GetRestCatalogOptionsForRelation(relationId)->baseUri) != 0)
		return;

	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("catalog table %s.%s of unmanaged REST catalog table \"%s\" belongs to "
					"table \"%s\"", namespaceName, tableName, get_rel_name(relationId),
					get_rel_name(internalRelationId)),
			 errdetail("pg_lake keeps the files of \"%s\" in its own catalogs.",
					   get_rel_name(internalRelationId))));
}


/*
 * ReadExternalTableMetadata returns the metadata of the snapshot the current
 * statement reads, which the external catalog cache holds for it.
 */
static IcebergTableMetadata *
ReadExternalTableMetadata(Oid relationId)
{
	char	   *metadataLocation = GetIcebergMetadataLocation(relationId, false);

	return ReadIcebergTableMetadataForRelation(relationId, metadataLocation);
}


/*
 * ErrorIfUnsupportedWriteSchema errors for columns we cannot write correctly:
 * fixed(L), which we would write as binary, and required fields below the top
 * level, where nothing stops a NULL the way NOT NULL does for a column.
 */
static void
ErrorIfUnsupportedWriteSchema(Oid relationId, IcebergTableMetadata * metadata)
{
	IcebergTableSchema *schema = GetCurrentIcebergTableSchema(metadata);

	for (size_t i = 0; i < schema->fields_length; i++)
		ErrorIfUnsupportedWriteField(relationId, schema->fields[i].name,
									 schema->fields[i].type);
}


static void
ErrorIfUnsupportedWriteField(Oid relationId, const char *name, Field * field)
{
	bool		nestedRequired = false;

	switch (field->type)
	{
		case FIELD_TYPE_SCALAR:
			if (strncmp(field->field.scalar.typeName, "fixed", strlen("fixed")) == 0)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("writing to unmanaged REST catalog table \"%s\" is not supported",
								get_rel_name(relationId)),
						 errdetail("Column \"%s\" has Iceberg type %s.", name,
								   field->field.scalar.typeName)));
			return;

		case FIELD_TYPE_LIST:
			nestedRequired = field->field.list.elementRequired;
			ErrorIfUnsupportedWriteField(relationId, name, field->field.list.element);
			break;

		case FIELD_TYPE_MAP:
			/* map keys are always required, and a NULL key cannot be written */
			nestedRequired = field->field.map.valueRequired;
			ErrorIfUnsupportedWriteField(relationId, name, field->field.map.key);
			ErrorIfUnsupportedWriteField(relationId, name, field->field.map.value);
			break;

		case FIELD_TYPE_STRUCT:
			for (size_t i = 0; i < field->field.structType.nfields; i++)
			{
				FieldStructElement *element = &field->field.structType.fields[i];

				nestedRequired |= element->required;
				ErrorIfUnsupportedWriteField(relationId, name, element->type);
			}
			break;
	}

	if (nestedRequired)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("writing to unmanaged REST catalog table \"%s\" is not supported",
						get_rel_name(relationId)),
				 errdetail("Column \"%s\" has a required nested field.", name)));
}


/*
 * ErrorIfUnsupportedPartitioning errors for a table with a partition field we
 * cannot compute or summarize: one with a void or unknown transform, or whose
 * source is not a column of the current schema, in a spec a write can touch.
 */
static void
ErrorIfUnsupportedPartitioning(Oid relationId, IcebergTableMetadata * metadata)
{
	IcebergTableSchema *schema = GetCurrentIcebergTableSchema(metadata);

	foreach_ptr(IcebergPartitionSpec, spec, UsedPartitionSpecs(metadata))
	{
		for (size_t fieldIndex = 0; fieldIndex < spec->fields_length; fieldIndex++)
		{
			IcebergPartitionSpecField *specField = &spec->fields[fieldIndex];
			bool		hasSourceColumn = false;

			for (size_t schemaIndex = 0; schemaIndex < schema->fields_length; schemaIndex++)
			{
				if (schema->fields[schemaIndex].id == specField->source_id)
					hasSourceColumn = true;
			}

			if (!PartitionTransformCanPrune(specField->transform) || !hasSourceColumn)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("writing to unmanaged REST catalog table \"%s\" is not supported",
								get_rel_name(relationId)),
						 errdetail("Partition field \"%s\" of partition spec %d %s.",
								   specField->name, spec->spec_id,
								   !hasSourceColumn ?
								   "is not on a top-level column of the current schema" :
								   psprintf("has transform \"%s\"", specField->transform))));
		}
	}
}


/*
 * UsedPartitionSpecs returns the partition specs a write can touch: the
 * default spec, which new files take, and the specs of the manifests of the
 * snapshot that list live files, which deletion files and rewritten
 * manifests take.
 */
static List *
UsedPartitionSpecs(IcebergTableMetadata * metadata)
{
	List	   *usedSpecIds = list_make1_int(metadata->default_spec_id);
	bool		missingOk = true;
	IcebergSnapshot *snapshot = GetCurrentSnapshot(metadata, missingOk);

	if (snapshot != NULL)
	{
		foreach_ptr(IcebergManifest, manifest, FetchManifestsFromSnapshot(snapshot, NULL))
		{
			/* a manifest of only deleted entries lists no file we touch */
			if (manifest->added_files_count + manifest->existing_files_count == 0)
				continue;

			usedSpecIds = list_append_unique_int(usedSpecIds, manifest->partition_spec_id);
		}
	}

	List	   *usedSpecs = NIL;

	for (size_t specIndex = 0; specIndex < metadata->partition_specs_length; specIndex++)
	{
		IcebergPartitionSpec *spec = &metadata->partition_specs[specIndex];

		if (list_member_int(usedSpecIds, spec->spec_id))
			usedSpecs = lappend(usedSpecs, spec);
	}

	return usedSpecs;
}


/*
 * UsedPartitionTransformList returns the partition transforms of the specs a
 * write can touch. Other specs may be on dropped columns.
 */
static List *
UsedPartitionTransformList(Oid relationId, IcebergTableMetadata * metadata)
{
	List	   *partitionFields = NIL;

	foreach_ptr(IcebergPartitionSpec, spec, UsedPartitionSpecs(metadata))
	{
		for (size_t fieldIndex = 0; fieldIndex < spec->fields_length; fieldIndex++)
			partitionFields = lappend(partitionFields, &spec->fields[fieldIndex]);
	}

	return GetPartitionTransformsFromSpecFields(relationId, partitionFields);
}


/*
 * GetExternalTableDefaultSpec returns the default partition spec of an
 * unmanaged REST catalog table, as of the snapshot the transaction reads.
 */
IcebergPartitionSpec *
GetExternalTableDefaultSpec(Oid relationId)
{
	IcebergTableMetadata *metadata = ReadExternalTableMetadata(relationId);

	for (size_t specIndex = 0; specIndex < metadata->partition_specs_length; specIndex++)
	{
		if (metadata->partition_specs[specIndex].spec_id == metadata->default_spec_id)
			return &metadata->partition_specs[specIndex];
	}

	ereport(ERROR,
			(errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("table \"%s\" has no partition spec %d",
					get_rel_name(relationId), metadata->default_spec_id)));
}


/*
 * GetExternalTableDataFilePartition returns the partition and spec of a data
 * file of an external table: one the transaction added, or one in the
 * snapshot it read. Deletion files go into the partition of their data file.
 */
Partition *
GetExternalTableDataFilePartition(Oid relationId, const char *path, int32 *partitionSpecId)
{
	foreach_ptr(ExternalTableChange, change, ExternalTableChanges)
	{
		if (change->relationId != relationId)
			continue;

		foreach_ptr(TableMetadataOperation, operation, change->operations)
		{
			if (operation->type == DATA_FILE_ADD && operation->content == CONTENT_DATA &&
				strcmp(operation->path, path) == 0)
			{
				*partitionSpecId = operation->partitionSpecId;
				return operation->partition;
			}
		}
	}

	ExternalTableFiles *tableFiles = GetExternalTableFiles(relationId);
	ExternalTableFile *file = hash_search(tableFiles->dataFiles, path, HASH_FIND, NULL);

	if (file == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("could not find data file %s of table \"%s\"",
						path, get_rel_name(relationId))));

	*partitionSpecId = file->partitionSpecId;
	return file->partition;
}


/*
 * GetExternalTableFiles returns the data files of the snapshot of an external
 * table that the transaction reads, by path, reading them from the manifests
 * once per transaction.
 */
static ExternalTableFiles *
GetExternalTableFiles(Oid relationId)
{
	foreach_ptr(ExternalTableFiles, tableFiles, ExternalTableFileLists)
	{
		if (tableFiles->relationId == relationId)
			return tableFiles;
	}

	IcebergTableMetadata *metadata = ReadExternalTableMetadata(relationId);
	List	   *dataFiles = NIL;
	List	   *deleteFiles = NIL;

	FetchAllDataAndDeleteFilesFromCurrentSnapshot(metadata, &dataFiles, &deleteFiles);

	MemoryContext oldContext = MemoryContextSwitchTo(TopTransactionContext);
	ExternalTableFiles *tableFiles = palloc0(sizeof(ExternalTableFiles));

	tableFiles->relationId = relationId;
	tableFiles->dataFiles = CreatePathHash(sizeof(ExternalTableFile));

	foreach_ptr(DataFile, dataFile, dataFiles)
	{
		ErrorIfPathTooLong(dataFile->file_path);

		ExternalTableFile *file =
			hash_search(tableFiles->dataFiles, dataFile->file_path, HASH_ENTER, NULL);

		file->partitionSpecId = dataFile->partition_spec_id;
		file->partition = CopyPartition(&dataFile->partition);
	}

	ExternalTableFileLists = lappend(ExternalTableFileLists, tableFiles);

	MemoryContextSwitchTo(oldContext);

	return tableFiles;
}


/*
 * TableChangeJson returns the table-changes entry that commits updates to the
 * table, on condition that the catalog still has the table, main branch
 * snapshot, schema and partition spec of metadata.
 */
static char *
TableChangeJson(Oid relationId, IcebergTableMetadata * metadata, List *updates)
{
	StringInfo	change = makeStringInfo();

	appendStringInfoString(change, "{\"identifier\":{\"namespace\":[");
	appendStringInfoString(change, EscapeJson(GetRestCatalogNamespace(relationId)));
	appendStringInfoString(change, "],\"name\":");
	appendStringInfoString(change, EscapeJson(GetRestCatalogTableName(relationId)));
	appendStringInfoString(change, "},\"requirements\":[");

	/* the table we read, not one dropped and created again under its name */
	appendStringInfoString(change, "{\"type\":\"assert-table-uuid\",\"uuid\":");
	appendStringInfoString(change, EscapeJson(metadata->table_uuid));
	appendStringInfoString(change, "},");

	/* the snapshot we read, so a commit since then fails the request */
	bool		missingOk = true;
	IcebergSnapshot *snapshot = GetCurrentSnapshot(metadata, missingOk);

	appendStringInfoString(change,
						   "{\"type\":\"assert-ref-snapshot-id\",\"ref\":\"main\",\"snapshot-id\":");
	if (snapshot != NULL)
		appendStringInfo(change, INT64_FORMAT, snapshot->snapshot_id);
	else
		appendStringInfoString(change, "null");
	appendStringInfoString(change, "},");

	/*
	 * A schema or partition change adds no snapshot, but our files are
	 * written for the schema and field ids we read.
	 */
	appendStringInfo(change,
					 "{\"type\":\"assert-current-schema-id\",\"current-schema-id\":%d},"
					 "{\"type\":\"assert-last-assigned-field-id\",\"last-assigned-field-id\":%d},"
					 "{\"type\":\"assert-default-spec-id\",\"default-spec-id\":%d},"
					 "{\"type\":\"assert-last-assigned-partition-id\",\"last-assigned-partition-id\":%d}",
					 metadata->current_schema_id, metadata->last_column_id,
					 metadata->default_spec_id, metadata->last_partition_id);
	appendStringInfoString(change, "],\"updates\":[");

	foreach_ptr(RestCatalogRequest, request, updates)
	{
		if (request != linitial(updates))
			appendStringInfoChar(change, ',');

		appendStringInfoString(change, request->body);
	}

	appendStringInfoString(change, "]}");

	return change->data;
}

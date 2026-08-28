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
 * Functions for cleaning up orphaned files.
 */
#include "postgres.h"
#include "catalog/pg_type_d.h"
#include "funcapi.h"
#include "miscadmin.h"

#include "access/xact.h"

#include "pg_lake/cleanup/deletion_queue.h"
#include "pg_lake/extensions/pg_lake_table.h"
#include "pg_lake/pgduck/remote_storage.h"
#include "pg_lake/util/array_utils.h"
#include "pg_extension_base/spi_helpers.h"
#include "datatype/timestamp.h"
#include "storage/procarray.h"
#include "utils/tuplestore.h"

#define DELETION_QUEUE_TABLE "lake_engine.deletion_queue"


/* managed by GUC */
int			OrphanedFileRetentionPeriod = 60 * 60 * 24 * 10;	/* 10 days */

/* managed by GUC, not exposed to the users */
int			VacuumFileRemoveMaxRetries = 145;
int			VacuumFileRemoveRetryInterval = 600;	/* 10 minutes */
bool		DeletionQueueTolerateDeadPointers = true;

/*
 * DeletionQueueEntry represents a deletion entry from the
 * deletion queue.
 */
typedef struct DeletionQueueEntry
{
	char	   *path;
	TimestampTz orphanedAt;
	int			retryCount;
	bool		isPrefix;
	bool		resolveMetadata;
	char	   *fallbackPrefix;
}			DeletionQueueEntry;

static void RemoveDeletionQueuePathsFromCatalog(List *filePaths);
static void IncrementDeletionQueueRetryCount(List *failedRemovalPaths);
static bool ExpandMetadataResolveRecord(char *metadataPath, bool bestEffort);
static void EscalateResolveRecordToPrefix(char *metadataPath, char *fallbackPrefix);
static void ReplaceResolveRecordWithPrefix(char *metadataPath, char *prefix);
static void ErrorPathNotQueued(char *path);
static bool DeletionQueueLookup(char *path, bool *isResolveRecord);
static bool DeleteQueuedPrefix(char *path, bool isVerbose);


PG_FUNCTION_INFO_V1(flush_deletion_queue);
PG_FUNCTION_INFO_V1(resolve_deletion_queue_path);
PG_FUNCTION_INFO_V1(forget_deletion_queue_path);


/*
 * flush_deletion_queue removes all eligible files from
 * the deletion queue.
 */
Datum
flush_deletion_queue(PG_FUNCTION_ARGS)
{
	Oid			relationId = PG_GETARG_OID(0);
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC);

	/*
	 * The deletes below reach object storage under whatever secrets
	 * pgduck_server already holds, which for these files is the standing
	 * configuration rather than anything vended: credentials are vended only
	 * for read-only tables, and a read-only table owns none of the files it
	 * reads, so it never queues a delete here.
	 *
	 * Resolving here instead is not possible without the engine knowing what
	 * a catalog is, and would not help the case that matters anyway: an "all
	 * tables" drain covers files whose table is already dropped, and a
	 * dropped relation can no longer be resolved.
	 */

	/* remove all */
	bool		isFull = true;
	bool		isVerbose = false;
	List	   *relationIdList = OidIsValid(relationId) ? list_make1_oid(relationId) : NIL;
	List	   *deletionQueueRecords = GetDeletionQueueRecords(relationIdList, isFull,
															   PER_LOOP_FILE_CLEANUP_LIMIT);

	/* removes everything it can, so there is no budget to report back on */
	RemoveDeletionQueueRecords(deletionQueueRecords, isVerbose, NULL);

	ListCell   *fileCell = NULL;

	foreach(fileCell, deletionQueueRecords)
	{
		DeletionQueueEntry *deletedFile = lfirst(fileCell);

		Datum		values[] = {CStringGetTextDatum(deletedFile->path)};
		bool		nulls[] = {false};

		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	PG_RETURN_VOID();
}

/*
 * ErrorPathNotQueued reports a path the deletion queue does not hold.
 */
static void
ErrorPathNotQueued(char *path)
{
	ereport(ERROR,
			(errcode(ERRCODE_UNDEFINED_OBJECT),
			 errmsg("%s is not in the deletion queue", path)));
}


/*
 * resolve_deletion_queue_path re-aims a resolve_metadata row at an
 * operator-supplied prefix: the row is replaced by an is_prefix row, so the next
 * drain pass removes everything under the prefix instead of walking the
 * metadata.
 *
 * This is for a row cleanup cannot resolve and has no remembered prefix to fall
 * back on -- a custom location, or a row queued before the prefix was recorded.
 * The prefix has to contain the queued path, which rules out aiming at an
 * unrelated prefix or at the whole bucket, but whether it holds anything besides
 * the dropped table is the operator's judgement.
 */
Datum
resolve_deletion_queue_path(PG_FUNCTION_ARGS)
{
	char	   *queuedPath = text_to_cstring(PG_GETARG_TEXT_PP(0));
	char	   *prefix = text_to_cstring(PG_GETARG_TEXT_PP(1));

	int			prefixLength = strlen(prefix);

	while (prefixLength > 0 && prefix[prefixLength - 1] == '/')
		prefixLength--;

	prefix = pnstrdup(prefix, prefixLength);

	if (prefixLength == 0 ||
		strncmp(queuedPath, prefix, prefixLength) != 0 ||
		queuedPath[prefixLength] != '/')
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("%s is not under %s", queuedPath, prefix),
				 errhint("Only the prefix a queued path lies under can replace it.")));
	}

	bool		isResolveRecord = false;

	if (!DeletionQueueLookup(queuedPath, &isResolveRecord))
		ErrorPathNotQueued(queuedPath);

	if (!isResolveRecord)
	{
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("%s is not queued as metadata to resolve", queuedPath),
				 errhint("Only a resolve_metadata row can be replaced by a prefix.")));
	}

	ReplaceResolveRecordWithPrefix(queuedPath, prefix);

	PG_RETURN_VOID();
}


/*
 * forget_deletion_queue_path drops a path from the deletion queue without
 * removing anything from object storage, for a row that will never succeed and
 * whose files the operator takes over.
 */
Datum
forget_deletion_queue_path(PG_FUNCTION_ARGS)
{
	char	   *queuedPath = text_to_cstring(PG_GETARG_TEXT_PP(0));
	bool		isResolveRecord = false;

	if (!DeletionQueueLookup(queuedPath, &isResolveRecord))
		ErrorPathNotQueued(queuedPath);

	RemoveDeletionQueuePathsFromCatalog(list_make1(queuedPath));

	PG_RETURN_VOID();
}


/*
 * RemoveDeletionQueueRecords removes all files that are no longer referenced .
 * Returns true if at least one file was successfully removed and nothing
 * failed, which is the signal to the caller that another pass is worth doing.
 *
 * The walk stops at the first record it could not remove: whatever the object
 * store is unhappy about is rarely specific to one path, so trying the rest
 * mostly buys a failed request and a retry_count per record. The records left
 * unattempted keep their row and their retry_count, so the next pass picks them
 * up; the one that failed is held back by IncrementDeletionQueueRetryCount
 * until VacuumFileRemoveRetryInterval has passed.
 *
 * When filesRemoved is given it reports how many of the records were actually
 * removed, which is fewer than the number of records whenever a removal failed.
 * Callers that spend a budget on this count what they removed, not what they
 * claimed, so paths that can never be removed do not consume the budget over
 * and over.
 */
bool
RemoveDeletionQueueRecords(List *deletionQueueRecords, bool isVerbose, int *filesRemoved)
{
	List	   *deletedFilePathList = NIL;
	List	   *failedFilePathList = NIL;

	/*
	 * Set when we expanded a resolve_metadata row into new per-file rows:
	 * that pass may delete nothing itself but produced work, so keep
	 * draining.
	 */
	bool		producedNewDeletionRows = false;

	/* set once a record could not be removed, which ends the walk */
	bool		removalFailed = false;

	ListCell   *cleanupRecordCell = NULL;

	/*
	 * The queue holds two kinds of rows. A direct row names an object to
	 * delete now (a file, or the whole tree under a prefix when is_prefix is
	 * set). A deferred-drop row (resolve_metadata) instead names a dropped
	 * table's metadata.json: we resolve it into its referenced files, enqueue
	 * those as direct rows, and convert the metadata.json row into a direct
	 * row -- a following drain pass then deletes them all.
	 *
	 * We persist the resolved files rather than resolving-and-deleting inline
	 * so the expensive metadata walk is paid once: each file then gets the
	 * normal retry_count budget and batching, and an interrupted VACUUM
	 * resumes from committed rows.
	 *
	 * Plain file rows are not deleted one by one. They are collected into
	 * batches of FILE_DELETION_BATCH_SIZE and removed with one object-store
	 * request per batch, because a request per file made draining a large
	 * queue take time proportional to the number of files -- with the whole
	 * vacuum cycle, and therefore catalog publication, waiting behind it.
	 */
	List	   *deletionBatch = NIL;
	int			prefixesDeleted = 0;
	int			metadataResolved = 0;

	foreach(cleanupRecordCell, deletionQueueRecords)
	{
		DeletionQueueEntry *entry = lfirst(cleanupRecordCell);

		if (entry->resolveMetadata)
		{
			ereport(isVerbose ? INFO : DEBUG1,
					(errmsg("resolving referenced files of dropped table metadata %s",
							entry->path)));

			bool		bestEffort = false;

			if (ExpandMetadataResolveRecord(entry->path, bestEffort))
			{
				producedNewDeletionRows = true;
				metadataResolved++;
			}
			else if (entry->retryCount > 0 && entry->fallbackPrefix != NULL)
			{
				/*
				 * Resolution has now failed more than once, so this is more
				 * likely a metadata.json we will never be able to walk (a
				 * manifest removed out of band, say) than a store that
				 * happens to be unreachable. Delete the table's prefix
				 * instead: it covers everything the walk would have found,
				 * and is only remembered for tables whose storage we manage.
				 */
				EscalateResolveRecordToPrefix(entry->path, entry->fallbackPrefix);
				producedNewDeletionRows = true;
			}
			else if (entry->retryCount > 0 && DeletionQueueTolerateDeadPointers &&
					 ExpandMetadataResolveRecord(entry->path, true))
			{
				/*
				 * No prefix to fall back on, so reclaim whatever the metadata
				 * still reaches rather than nothing at all. What hung off a
				 * dead pointer is reported and left in object storage.
				 */
				producedNewDeletionRows = true;
				metadataResolved++;
			}
			else
			{
				/*
				 * Could not resolve (e.g. object store unreachable); leave
				 * the row and retry later.
				 */
				failedFilePathList = lappend(failedFilePathList, entry->path);
				removalFailed = true;
				break;
			}

			continue;
		}

		if (entry->isPrefix)
		{
			/*
			 * A prefix row expands into an unbounded listing plus delete, so
			 * it stays a request of its own.
			 */
			if (!DeleteQueuedPrefix(entry->path, isVerbose))
			{
				failedFilePathList = lappend(failedFilePathList, entry->path);
				removalFailed = true;
				break;
			}

			deletedFilePathList = lappend(deletedFilePathList, entry->path);
			prefixesDeleted++;

			continue;
		}

		ereport(isVerbose ? INFO : DEBUG1,
				(errmsg("deleting expired file %s", entry->path)));

		deletionBatch = lappend(deletionBatch, entry->path);

		if (list_length(deletionBatch) >= FILE_DELETION_BATCH_SIZE)
		{
			if (!DeleteRemoteFileBatch(deletionBatch, &deletedFilePathList,
									   &failedFilePathList))
			{
				removalFailed = true;
				break;
			}

			deletionBatch = NIL;

			/*
			 * A batch is a long-running request; give the caller a chance to
			 * cancel the drain between batches.
			 */
			CHECK_FOR_INTERRUPTS();
		}
	}

	if (!removalFailed)
	{
		/* whatever did not fill a batch */
		removalFailed = !DeleteRemoteFileBatch(deletionBatch, &deletedFilePathList,
											   &failedFilePathList);
	}

	if (list_length(deletedFilePathList) > 0)
	{
		RemoveDeletionQueuePathsFromCatalog(deletedFilePathList);
	}

	if (list_length(failedFilePathList) > 0)
	{
		IncrementDeletionQueueRetryCount(failedFilePathList);
	}

	if (filesRemoved != NULL)
	{
		*filesRemoved = list_length(deletedFilePathList);
	}

	/* log a summary of what we did at LOG level */
	{
		int			totalDeleted = list_length(deletedFilePathList);
		int			totalFailed = list_length(failedFilePathList);
		int			filesDeleted = totalDeleted - prefixesDeleted;

		if (totalDeleted > 0 || totalFailed > 0 || metadataResolved > 0)
		{
			ereport(LOG,
					(errmsg("deletion queue: removed %d file(s) and %d prefix(es), "
							"resolved %d metadata record(s), %d failure(s)",
							filesDeleted, prefixesDeleted,
							metadataResolved, totalFailed)));
		}
	}

	/*
	 * Keep draining if we deleted something, or if we produced new per-file
	 * rows that the next pass still has to delete -- but not if a removal
	 * failed, in which case the paths this pass did not get to wait for the
	 * next cleanup cycle.
	 */
	if (removalFailed)
	{
		return false;
	}

	return list_length(deletedFilePathList) > 0 || producedNewDeletionRows;
}


/*
 * DeleteQueuedPrefix removes the whole tree under the prefix named by a
 * deletion-queue row with is_prefix set, and reports whether the removal
 * succeeded.
 */
static bool
DeleteQueuedPrefix(char *path, bool isVerbose)
{
	ereport(isVerbose ? INFO : DEBUG1,
			(errmsg("deleting expired prefix %s", path)));

	return DeleteRemotePrefix(path);
}


/*
 * ExpandMetadataResolveRecord turns a deferred-drop resolve_metadata row into
 * concrete deletion rows: it resolves the metadata.json into the files it
 * references and enqueues them as normal, immediately-eligible rows, then
 * converts the resolve_metadata row itself into a normal file row (the walk
 * returns the metadata.json too). It only enqueues; a later drain pass does
 * the deletes (see RemoveDeletionQueueRecords for why we persist rather than
 * delete inline).
 *
 * Resolution calls lake_iceberg.find_all_referenced_files() by name over SPI,
 * so this engine layer needs no link-time dependency on the iceberg layer. It
 * runs in its own subtransaction: on failure (e.g. object store unreachable)
 * we roll back and return false so the caller retries this row later without
 * aborting the rest of the drain.
 *
 * bestEffort switches to the variant that walks past pointers that object
 * storage says are gone instead of throwing. That reclaims what is still
 * reachable, so it only makes sense once the strict walk has failed more than
 * once, and it leaves behind whatever hung off a skipped pointer.
 *
 * The queue may already hold some of these paths (the metadata.json's own row
 * for sure, plus any previous_metadata/rotation leftovers or files shared with
 * another dropped table), so a plain INSERT would hit the primary key and
 * abort. ON CONFLICT (path) DO UPDATE ... WHERE path = $1 handles that in one
 * statement: it converts only the metadata.json row into a normal file row and
 * no-ops every other conflict, leaving those rows' retention untouched. (A
 * DELETE-then-reinsert CTE cannot do this -- WITH sub-statements share one
 * snapshot, so the insert's ON CONFLICT would not see the sibling delete and
 * would drop the metadata.json.)
 */
static bool
ExpandMetadataResolveRecord(char *metadataPath, bool bestEffort)
{
	MemoryContext savedContext = CurrentMemoryContext;
	volatile bool resolved = true;

	BeginInternalSubTransaction(NULL);

	PG_TRY();
	{
		bool		readOnly = false;

		SPI_START_EXTENSION_OWNER(PgLakeTable);

		/*
		 * orphaned_at is NULL so the files are eligible for deletion right
		 * away: the retention window was already served while this metadata
		 * row waited in the queue.
		 *
		 * find_all_referenced_files returns the metadata.json itself, which
		 * is already queued as our resolve_metadata row, so that row needs
		 * converting to a normal file row too. The DO UPDATE ... WHERE does
		 * this in the same statement: it fires only for the metadata.json's
		 * own row and no-ops every other conflict (a previous_metadata/
		 * rotation leftover, or a file shared with another dropped table),
		 * leaving their retention untouched.
		 */
		{
			char	   *resolveFunction = bestEffort ?
				"lake_iceberg.find_all_referenced_files_best_effort" :
				"lake_iceberg.find_all_referenced_files";

			char	   *insertQuery = psprintf(
											   "INSERT INTO " DELETION_QUEUE_TABLE " "
											   "(path, table_name, orphaned_at, is_prefix, resolve_metadata) "
											   "SELECT f.path, NULL, NULL, false, false "
											   "FROM %s($1) f "
											   "ON CONFLICT (path) DO UPDATE "
											   "SET resolve_metadata = false, orphaned_at = NULL "
											   "WHERE deletion_queue.path OPERATOR(pg_catalog.=) $1",
											   resolveFunction);

			DECLARE_SPI_ARGS(1);
			SPI_ARG_VALUE(1, TEXTOID, metadataPath, false);

			SPI_EXECUTE(insertQuery, readOnly);
		}

		SPI_END();

		ReleaseCurrentSubTransaction();
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(savedContext);
		ErrorData  *edata = CopyErrorData();

		FlushErrorState();

		RollbackAndReleaseCurrentSubTransaction();

		/*
		 * Surface the failure as a WARNING (a cancellation keeps ERROR and
		 * propagates), then swallow it as resolved = false so the caller
		 * retries this row later and keeps draining the rest of the queue.
		 * The read-only metadata walk touches no tracked-metadata or
		 * REST-catalog state, so there is nothing to reset here.
		 */
		if (edata->sqlerrcode != ERRCODE_QUERY_CANCELED)
			edata->elevel = WARNING;

		ThrowErrorData(edata);

		resolved = false;
	}
	PG_END_TRY();

	return resolved;
}


/*
 * EscalateResolveRecordToPrefix replaces a resolve_metadata row that cannot be
 * expanded with an is_prefix row for the dropped table's location, which a
 * following drain pass removes wholesale.
 *
 * The prefix is what was recorded when the row was queued, and is only recorded
 * for a table at its default managed location, so nothing outside the dropped
 * table can be under it. Deriving it here from the metadata.json path instead
 * would risk a custom location or a prefix shared with another table.
 *
 * The metadata.json is under the prefix, so dropping its row loses nothing: the
 * prefix delete covers it. A prefix row may already exist -- the eager drop path
 * queues one for the same location when its own walk fails -- in which case
 * there is nothing to add.
 */
static void
EscalateResolveRecordToPrefix(char *metadataPath, char *fallbackPrefix)
{
	ereport(WARNING,
			(errmsg("could not resolve the files referenced by %s", metadataPath),
			 errdetail("Queued %s to be removed as a whole instead.",
					   fallbackPrefix)));

	ReplaceResolveRecordWithPrefix(metadataPath, fallbackPrefix);
}


/*
 * ReplaceResolveRecordWithPrefix swaps a resolve_metadata row for an is_prefix
 * row over the given prefix. The caller decides that the prefix holds nothing
 * but the dropped table.
 */
static void
ReplaceResolveRecordWithPrefix(char *metadataPath, char *prefix)
{
	char	   *query =
		"WITH removed AS ("
		"    DELETE FROM " DELETION_QUEUE_TABLE " "
		"    WHERE path OPERATOR(pg_catalog.=) $1 "
		"    RETURNING 1"
		") "
		"INSERT INTO " DELETION_QUEUE_TABLE " "
		"(path, table_name, orphaned_at, is_prefix, resolve_metadata) "
		"SELECT $2, NULL, NULL, true, false FROM removed "
		"ON CONFLICT (path) DO NOTHING";

	DECLARE_SPI_ARGS(2);
	SPI_ARG_VALUE(1, TEXTOID, metadataPath, false);
	SPI_ARG_VALUE(2, TEXTOID, prefix, false);

	/* switch to schema owner, we assume callers checked permissions */
	SPI_START_EXTENSION_OWNER(PgLakeTable);

	bool		readOnly = false;

	SPI_EXECUTE(query, readOnly);

	SPI_END();
}


/*
 * DeletionQueueLookup returns whether the queue holds a row for the given path,
 * and if so whether it is a resolve_metadata row.
 */
static bool
DeletionQueueLookup(char *path, bool *isResolveRecord)
{
	char	   *query =
		"SELECT resolve_metadata FROM " DELETION_QUEUE_TABLE " "
		"WHERE path OPERATOR(pg_catalog.=) $1";

	DECLARE_SPI_ARGS(1);
	SPI_ARG_VALUE(1, TEXTOID, path, false);

	SPI_START_EXTENSION_OWNER(PgLakeTable);

	bool		readOnly = true;

	SPI_EXECUTE(query, readOnly);

	bool		found = SPI_processed == 1;

	if (found)
	{
		bool		isNull;

		*isResolveRecord = GET_SPI_VALUE(BOOLOID, 0, 1, &isNull);
	}

	SPI_END();

	return found;
}


/*
* RemoveDeletionQueuePathsFromCatalog removes the given paths from the
* deletion queue catalog.
*/
static void
RemoveDeletionQueuePathsFromCatalog(List *filePaths)
{
	ArrayType  *failedRemovalPathsArray = StringListToArray(filePaths);

	char	   *query =
		"DELETE FROM " DELETION_QUEUE_TABLE " "
		"WHERE path OPERATOR(pg_catalog.=) ANY($1)";

	DECLARE_SPI_ARGS(1);

	SPI_ARG_VALUE(1, TEXTARRAYOID, failedRemovalPathsArray, false);

	/* switch to schema owner, we assume callers checked permissions */
	SPI_START_EXTENSION_OWNER(PgLakeTable);

	bool		readOnly = false;

	SPI_EXECUTE(query, readOnly);

	SPI_END();
}


/*
* IncrementDeletionQueueRetryCount increments the retry count
* for the given paths in the deletion queue, and records when the failed
* attempt happened so the next one can be held off for
* VacuumFileRemoveRetryInterval (see GetDeletionQueueRecords).
*
* A path whose new count is past VacuumFileRemoveMaxRetries is out of automatic
* retries: it stays queued but no vacuum pass will claim it again, so say so
* once rather than leaving it to be noticed by whoever eventually reads the
* queue.
*/
static void
IncrementDeletionQueueRetryCount(List *failedRemovalPaths)
{
	ArrayType  *failedRemovalPathsArray = StringListToArray(failedRemovalPaths);
	bool		readOnly = false;

	char	   *updateQuery =
		"UPDATE " DELETION_QUEUE_TABLE " "
		"SET retry_count = retry_count + 1, last_attempt_at = pg_catalog.now() "
		"WHERE path OPERATOR(pg_catalog.=) ANY($1) "
		"RETURNING path, retry_count";

	DECLARE_SPI_ARGS(1);

	SPI_ARG_VALUE(1, TEXTARRAYOID, failedRemovalPathsArray, false);

	/* switch to schema owner, we assume callers checked permissions */
	SPI_START_EXTENSION_OWNER(PgLakeTable);

	SPI_EXECUTE(updateQuery, readOnly);

	for (int rowIndex = 0; rowIndex < SPI_processed; rowIndex++)
	{
		bool		isNull;
		int			retryCount = GET_SPI_VALUE(INT4OID, rowIndex, 2, &isNull);

		if (retryCount != VacuumFileRemoveMaxRetries + 1)
			continue;

		char	   *path = GET_SPI_VALUE(TEXTOID, rowIndex, 1, &isNull);

		ereport(WARNING,
				(errmsg("giving up on removing %s after %d attempts",
						path, retryCount),
				 errdetail("The path stays in the deletion queue but is no "
						   "longer retried automatically."),
				 errhint("Use lake_engine.flush_deletion_queue() to retry it.")));
	}

	SPI_END();
}


/*
 * GetDeletionQueueRecords gets a list of paths that are eligible for
 * deletion, meaning delete_after condition is met on DELETION_QUEUE_TABLE.
 *
 * It claims the rows of all tables in relationIdList together, so that the
 * caller removes them in shared batches rather than with at least one
 * request per table. With relationIdList NIL it claims the rows of tables
 * that no longer exist.
 *
 * Unless isFull is set, at most maxRecords rows are claimed, capped at
 * PER_LOOP_FILE_CLEANUP_LIMIT so that one pass cannot hold a transaction open
 * for an unbounded amount of work no matter what the caller asks for. Callers
 * that drain in a loop under a budget of their own pass what is left of that
 * budget, so the budget is respected exactly rather than to the nearest pass.
 *
 * A row that failed within the last VacuumFileRemoveRetryInterval is also left
 * alone, so a path that cannot be removed is retried on a clock rather than
 * once per pass. Without it a pass rate the callers do not control decides both
 * halves of the retry budget: the path is re-claimed by every pass, each of
 * those passes pays the cost of finding out which path in its batch failed,
 * and retry_count reaches VacuumFileRemoveMaxRetries in whatever time that many
 * passes take -- minutes when a drain is catching up on a backlog, rather than
 * the day the default is sized for.
 *
 * isFull skips both the backoff and the retry ceiling: that is the manual flush,
 * where the caller is asking to try everything now, including the paths that ran
 * out of automatic retries.
 */
List *
GetDeletionQueueRecords(List *relationIdList, bool isFull, int maxRecords)
{
	MemoryContext callerContext = CurrentMemoryContext;
	List	   *result = NIL;

	StringInfo	query = makeStringInfo();

	appendStringInfo(query,
					 "WITH del AS (");

	if (relationIdList != NIL)
	{
		appendStringInfo(query,
						 "    SELECT ctid, path, orphaned_at, retry_count, is_prefix, resolve_metadata, fallback_prefix "
						 "    FROM " DELETION_QUEUE_TABLE " "
						 "    WHERE (orphaned_at IS NULL or pg_catalog.now() OPERATOR(pg_catalog.>=) (orphaned_at OPERATOR(pg_catalog.+) INTERVAL '%d seconds')) AND "
             "      table_name::pg_catalog.oid OPERATOR(pg_catalog.=) ANY($1) ",
             OrphanedFileRetentionPeriod);

		if (!isFull)
			appendStringInfo(query,
							 "      AND retry_count OPERATOR(pg_catalog.<=) %d "
							 "      AND (last_attempt_at IS NULL OR pg_catalog.now() OPERATOR(pg_catalog.>=) (last_attempt_at OPERATOR(pg_catalog.+) INTERVAL '%d seconds')) ",
							 VacuumFileRemoveMaxRetries, VacuumFileRemoveRetryInterval);

		appendStringInfoString(query, " FOR UPDATE");
	}
	else
	{
		/*
		 * This is for dropped tables, so join with pg_class to find all
		 * entries in the DELETION_QUEUE_TABLE that are not associated with
		 * any existing table.
		 */
		appendStringInfo(query,
						 "    SELECT del.ctid, del.path, del.orphaned_at, del.retry_count, del.is_prefix, del.resolve_metadata, del.fallback_prefix "
						 "    FROM " DELETION_QUEUE_TABLE " del "
						 "    LEFT JOIN pg_catalog.pg_class c ON c.oid OPERATOR(pg_catalog.=) del.table_name "
						 "    WHERE (del.orphaned_at IS NULL or pg_catalog.now() OPERATOR(pg_catalog.>=) (del.orphaned_at OPERATOR(pg_catalog.+) INTERVAL '%d seconds')) AND "
						 "          c.oid IS NULL ",
						 OrphanedFileRetentionPeriod);

		if (!isFull)
			appendStringInfo(query,
							 "      AND retry_count OPERATOR(pg_catalog.<=) %d "
							 "      AND (del.last_attempt_at IS NULL OR pg_catalog.now() OPERATOR(pg_catalog.>=) (del.last_attempt_at OPERATOR(pg_catalog.+) INTERVAL '%d seconds')) ",
							 VacuumFileRemoveMaxRetries, VacuumFileRemoveRetryInterval);

		appendStringInfoString(query, " FOR UPDATE OF del");
	}

	if (!isFull)
	{
		/*
		 * Clamp at 0 as well as at the per-pass limit. No caller asks for
		 * fewer than 0 rows today, but a negative LIMIT is an error rather
		 * than an empty result, and the callers that compute a remaining
		 * budget do so in another module.
		 */
		appendStringInfo(query,
						 "    LIMIT %d",
						 Max(Min(maxRecords, PER_LOOP_FILE_CLEANUP_LIMIT), 0));
	}

	appendStringInfo(query,
					 ") "
					 "SELECT path, orphaned_at, retry_count, is_prefix, resolve_metadata, fallback_prefix FROM del");

	/* $1 is only referenced by the claim for given tables */
	Oid			argTypes[1] = {OIDARRAYOID};
	Datum		argValues[1] = {0};
	int			argCount = 0;

	if (relationIdList != NIL)
	{
		argValues[0] = PointerGetDatum(OidListToArray(relationIdList));
		argCount = 1;
	}

	/* switch to schema owner, we assume callers checked permissions */
	SPI_START_EXTENSION_OWNER(PgLakeTable);

	bool		readOnly = false;

	SPI_execute_with_args(query->data, argCount, argTypes, argValues, NULL,
						  readOnly, 0);

	for (int rowIndex = 0; rowIndex < SPI_processed; rowIndex++)
	{
		bool		isNull;
		MemoryContext spiContext = MemoryContextSwitchTo(callerContext);

		DeletionQueueEntry *entry = palloc0(sizeof(DeletionQueueEntry));

		entry->path = GET_SPI_VALUE(TEXTOID, rowIndex, 1, &isNull);
		entry->orphanedAt = GET_SPI_VALUE(TIMESTAMPTZOID, rowIndex, 2, &isNull);
		entry->retryCount = GET_SPI_VALUE(INT4OID, rowIndex, 3, &isNull);
		entry->isPrefix = GET_SPI_VALUE(BOOLOID, rowIndex, 4, &isNull);
		entry->resolveMetadata = GET_SPI_VALUE(BOOLOID, rowIndex, 5, &isNull);

		Datum		fallbackPrefix = GET_SPI_DATUM(rowIndex, 6, &isNull);

		entry->fallbackPrefix = isNull ? NULL : TextDatumGetCString(fallbackPrefix);

		result = lappend(result, entry);

		MemoryContextSwitchTo(spiContext);
	}

	SPI_END();

	return result;
}


/*
 * ClearDeletionQueue removes every row from the deletion queue without deleting
 * the files they name.
 *
 * DELETE rather than TRUNCATE, because TRUNCATE would take ACCESS EXCLUSIVE on
 * a table a concurrent VACUUM drain writes, and a publication that does not
 * publish truncate would not replicate it, leaving the rows on the subscriber.
 */
void
ClearDeletionQueue(void)
{
	/* switch to schema owner, we assume callers checked permissions */
	SPI_START_EXTENSION_OWNER(PgLakeTable);

	bool		readOnly = false;

	SPI_execute("DELETE FROM " DELETION_QUEUE_TABLE, readOnly, 0);

	SPI_END();
}


/*
* InsertPrefixDeletionRecord adds a prefix into the deletion queue for
* later removal. When the prefix is removed, all files under the prefix
* will be removed.
*/
void
InsertPrefixDeletionRecord(char *path, TimestampTz orphanedAt)
{
	InsertDeletionQueueRecordExtended(path, InvalidOid, orphanedAt, true, false, NULL);
}


/*
 * InsertDeletionQueueRecord adds a path into the deletion queue for
 * later removal.
 */
void
InsertDeletionQueueRecord(char *path, Oid relationId, TimestampTz orphanedAt)
{
	InsertDeletionQueueRecordExtended(path, relationId, orphanedAt, false, false, NULL);
}


/*
 * InsertMetadataResolveRecord queues a dropped table's metadata.json for
 * deferred resolution: VACUUM later resolves it into the exact referenced
 * files and deletes them (see ExpandMetadataResolveRecord).
 *
 * fallbackPrefix is where to delete from if that resolution turns out to be
 * impossible, and must be given only for a location the caller knows holds
 * nothing but this table (see EscalateResolveRecordToPrefix).
 */
void
InsertMetadataResolveRecord(char *metadataPath, Oid relationId, TimestampTz orphanedAt,
							char *fallbackPrefix)
{
	bool		isPrefix = false;
	bool		resolveMetadata = true;

	InsertDeletionQueueRecordExtended(metadataPath, relationId, orphanedAt,
									  isPrefix, resolveMetadata, fallbackPrefix);
}

/*
 * RequeueFailedRemovals hands paths whose removal from remote storage failed to
 * the deletion queue, so a failed removal is retried rather than lost. The
 * in-progress file queue has nowhere to record an attempt (see
 * RemoveInProgressFiles), while this queue has retry_count, the retry interval
 * and the cap that eventually retires a path, so a path that keeps failing
 * stays visible in a table instead of being left behind in the object store
 * with nothing pointing at it.
 *
 * The rows carry no table, because a path is all the in-progress queue knows
 * about them, and an untabled row is claimed by the dropped-table pass, which
 * the autovacuum worker runs ahead of the per-table ones. orphaned_at stays
 * NULL, since a path that reached the in-progress queue is already orphaned and
 * has no retention period left to wait out. The attempt that just failed is
 * recorded as the first one, so the next is held off for
 * VacuumFileRemoveRetryInterval rather than made again in the following pass.
 *
 * A path already in the queue is left as it is. The two queues are independent,
 * so the same path can be in both, and a unique violation here would abort the
 * whole pass -- including the removals that did succeed.
 */
void
RequeueFailedRemovals(List *paths, bool isPrefix)
{
	if (paths == NIL)
	{
		return;
	}

	char	   *query =
		"insert into " DELETION_QUEUE_TABLE " "
		"(path, table_name, is_prefix, retry_count, last_attempt_at) "
		"select requeued.path, $2, $3, 1, pg_catalog.now() "
		"from pg_catalog.unnest($1) AS requeued(path) "
		"on conflict (path) do nothing";

	DECLARE_SPI_ARGS(3);
	SPI_ARG_VALUE(1, TEXTARRAYOID, StringListToArray(paths), false);
	SPI_ARG_VALUE(2, OIDOID, InvalidOid, false);
	SPI_ARG_VALUE(3, BOOLOID, isPrefix, false);

	/* switch to schema owner, we assume callers checked permissions */
	SPI_START_EXTENSION_OWNER(PgLakeTable);

	bool		readOnly = false;

	SPI_EXECUTE(query, readOnly);

	SPI_END();
}


/*
* InsertDeletionQueueRecordExtended is the internal function to insert
* a record into the deletion queue. is_prefix marks a whole-prefix delete and
* resolve_metadata marks a metadata.json to be resolved into referenced files
* by VACUUM; the two are mutually exclusive. fallback_prefix only means anything
* for a resolve_metadata row.
*/
void
InsertDeletionQueueRecordExtended(char *path, Oid relationId, TimestampTz orphanedAt,
								  bool isPrefix, bool resolveMetadata,
								  char *fallbackPrefix)
{
	char	   *query =
		"insert into " DELETION_QUEUE_TABLE " "
		"(path, table_name, orphaned_at, is_prefix, resolve_metadata, fallback_prefix) "
		"values ($1,$2,$3,$4,$5,$6)";

	DECLARE_SPI_ARGS(6);
	SPI_ARG_VALUE(1, TEXTOID, path, false);
	SPI_ARG_VALUE(2, OIDOID, relationId, false);
	SPI_ARG_VALUE(3, TIMESTAMPTZOID, orphanedAt, orphanedAt == 0);
	SPI_ARG_VALUE(4, BOOLOID, isPrefix, false);
	SPI_ARG_VALUE(5, BOOLOID, resolveMetadata, false);
	SPI_ARG_VALUE(6, TEXTOID, fallbackPrefix, fallbackPrefix == NULL);

	/* switch to schema owner, we assume callers checked permissions */
	SPI_START_EXTENSION_OWNER(PgLakeTable);

	bool		readOnly = false;

	SPI_EXECUTE(query, readOnly);

	SPI_END();
}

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
#include "miscadmin.h"

#include "access/table.h"
#include "access/xact.h"
#include "access/genam.h"
#include "catalog/pg_class.h"
#include "catalog/pg_database.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_class.h"
#include "catalog/namespace.h"
#include "commands/dbcommands.h"
#include "commands/defrem.h"
#include "common/string.h"
#include "utils/syscache.h"
#include "storage/lock.h"
#include "storage/lmgr.h"
#include "pg_lake/cleanup/deletion_queue.h"
#include "pg_lake/cleanup/in_progress_files.h"
#include "pg_lake/fdw/data_files_catalog.h"
#include "pg_lake/ddl/utility_hook.h"
#include "pg_lake/ddl/vacuum.h"
#include "pg_lake/extensions/pg_lake_iceberg.h"
#include "pg_lake/fdw/pg_lake_table.h"
#include "pg_lake/fdw/schema_operations/register_field_ids.h"
#include "pg_lake/fdw/schema_operations/field_id_mapping_catalog.h"
#include "pg_lake/fdw/writable_table.h"
#include "pg_lake/iceberg/api.h"
#include "pg_lake/iceberg/catalog.h"
#include "pg_lake/iceberg/operations/manifest_merge.h"
#include "pg_lake/iceberg/operations/vacuum.h"
#include "pg_lake/parsetree/options.h"
#include "pg_lake/storage/storage_credentials.h"
#include "pg_lake/transaction/transaction_hooks.h"
#include "pg_lake/util/injection_points.h"
#include "pg_lake/util/rel_utils.h"
#include "pg_extension_base/pg_compat.h"
#include "pg_lake/transaction/track_iceberg_metadata_changes.h"
#include "pg_lake/object_store_catalog/object_store_catalog.h"
#include "pg_lake/rest_catalog/rest_catalog.h"
#include "pg_extension_base/spi_helpers.h"
#include "nodes/makefuncs.h"
#include "nodes/pg_list.h"
#include "utils/acl.h"
#include "utils/backend_status.h"
#include "utils/builtins.h"
#include "utils/catcache.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/ps_status.h"
#include "utils/snapmgr.h"

#include "pg_extension_base/base_workers.h"

/* managed by a GUC, not exposed to the user, mostly to ensure termination, compact at most 100 times */
int			MaxCompactionsPerVacuum = 100;

/*
 * The skip list of VacuumCompactDataFiles is a fixed array because it has to
 * outlive the transactions its rounds commit. At the default
 * MaxCompactionsPerVacuum the rounds run out before the array does.
 */
#define MAX_SKIPPED_COMPACTION_PARTITIONS 100

/* case insensitive */
#define PG_LAKE_ICEBERG_VACUUM_FLAG "iceberg"

/*
 * Managed by a GUC, not exposed to the user, see note in
 * VacuumRemoveInProgressFiles.
 */
int			MaxFileRemovalsPerVacuum = 10000;

/*
 * Set when a file removal loop stopped at MaxFileRemovalsPerVacuum with files
 * still queued, meaning the backlog outlives this cycle. The autovacuum loop
 * reads it to keep removing files without napping for
 * pg_lake_iceberg.autovacuum_naptime (10 minutes by default) while there is
 * known work pending. A VACUUM issued by a client sets it in its own backend,
 * where nothing reads it.
 */
static bool VacuumStoppedWithFilesQueued = false;


PG_FUNCTION_INFO_V1(pg_lake_iceberg_vacuum);
PG_FUNCTION_INFO_V1(pg_lake_catalog_export_worker);


static void VacuumRegisterMissingFieldsForAllTables(MemoryContext outOfTransactionMemoryContext);
static void PgLakeIcebergVacuumForTables(MemoryContext outOfTransactionMemoryContext,
										 bool firstLoop);
static void PgLakeIcebergRemoveFilesForTables(MemoryContext outOfTransactionMemoryContext);
static bool IsVacuumLakeTable(VacuumStmt *vacuumStmt);
static List *GetAutoVacuumEnabledTables(List *relationIdList);
static bool IsAutoVacuumEnabled(Oid relationId);
static bool IsAutoVacuumCompactDataFilesEnabled(Oid relationId);
static void VacuumLakeTables(ProcessUtilityParams * utilityParams);
static List *GetPgLakePartitionIds(Oid relationId);
static bool ProcessVacuumPgLakeIcebergFlag(VacuumStmt *vacuumStmt);
static void VacuumCompactDataFiles(Oid relationId, bool isFull, bool isVerbose);
static void AddCompactionStats(CompactionStats * total, CompactionStats * round);
static void VacuumCompactMetadata(Oid relationId, bool isVerbose);
static bool VacuumRemoveDeletionQueueRecords(List *relationIdList, bool isFull,
											 bool isVerbose);
static void VacuumRemoveInProgressFiles(Oid relationId, bool isFull, bool isVerbose);
static void VacuumRegisterMissingFields(Oid relationId);
static void PgLakeIcebergVacuumForRelation(Oid relationId, bool firstLoop);
static void ApplyAutovacuumLockTimeout(void);
static void VacuumTableInSeparateXacts(Oid relationId, bool isFull, bool isVerbose,
									   bool isAutoVacuum);
static void VacuumDroppedPgLakeIcebergTables(VacuumStmt *vacuumStmt);
static void VacuumRemoveDroppedTableFiles(void);
static void VacuumRemoveQueuedFilesForTables(List *relationIdList,
											 MemoryContext outOfTransactionMemoryContext);
static char *GetMetadataLocationPrefixForRelationId(Oid relationId);
static void VacuumConsumeTrackedIcebergMetadataChanges(bool isVerbose);


/*
* pg_lake_iceberg_vacuum is a function that continuously vacuums all iceberg
* tables on the server. This function powers auto-vacuum for iceberg tables via
* base worker registered.
 */
Datum
pg_lake_iceberg_vacuum(PG_FUNCTION_ARGS)
{
	bool		firstLoop = true;

	/* report application_name in pg_stat_activity */
	pgstat_report_appname("pg_lake autovacuum");

	/* report process name in ps (follows "pg_extension_base worker") */
	set_ps_display(psprintf("(pg_lake autovacuum for database %d)", MyDatabaseId));

	/*
	 * Vacuuming iceberg tables starts and commits transactions in a loop. To
	 * avoid memory allocation issues, certain data structures (e.g., relation
	 * IDs that need to be vacuumed) are allocated in a child context of
	 * CacheMemoryContext, which is reset on each loop iteration.
	 */
	MemoryContext outOfTransactionMemoryContext =
		AllocSetContextCreate(CacheMemoryContext, "pg_lake_iceberg vacuum",
							  ALLOCSET_DEFAULT_SIZES);


	START_TRANSACTION();
	{
		/*
		 * Before we start vacuuming, we need to register missing fields for
		 * all iceberg tables. This is a no-op for tables that already have
		 * all fields registered. In other words, only tables that have been
		 * created prior to v2.1 will have missing fields.
		 */
		VacuumRegisterMissingFieldsForAllTables(outOfTransactionMemoryContext);
	}
	END_TRANSACTION_NO_THROW(WARNING);

	TimestampTz lastVacuumTime = GetCurrentTimestamp();

	while (true)
	{
		TimestampTz currentTime = GetCurrentTimestamp();

		ApplyAutovacuumLockTimeout();

		if (IcebergAutovacuumEnabled &&
			TimestampDifferenceExceeds(lastVacuumTime, currentTime,
									   IcebergAutovacuumNaptime * 1000))
		{
			VacuumStoppedWithFilesQueued = false;

			START_TRANSACTION();
			{
				PgLakeIcebergVacuumForTables(outOfTransactionMemoryContext, firstLoop);
			}
			END_TRANSACTION_NO_THROW(WARNING);

			firstLoop = false;

			/* we wait for nap time _after_ vacuum completed */
			lastVacuumTime = GetCurrentTimestamp();
		}
		else if (IcebergAutovacuumEnabled && VacuumStoppedWithFilesQueued)
		{
			/*
			 * The last pass stopped on MaxFileRemovalsPerVacuum with files
			 * still queued, so we keep removing files without waiting a
			 * naptime first: a queue that grows faster than one naptime
			 * drains it never catches up.
			 *
			 * Only the file removal stages run here. A long deletion queue
			 * says nothing about how badly the data files need rewriting, and
			 * running the whole cycle back to back would compact much more
			 * often than the naptime asks for. lastVacuumTime is left alone
			 * for the same reason, so the other stages keep their schedule.
			 */
			VacuumStoppedWithFilesQueued = false;

			START_TRANSACTION();
			{
				PgLakeIcebergRemoveFilesForTables(outOfTransactionMemoryContext);
			}
			END_TRANSACTION_NO_THROW(WARNING);
		}

		MemoryContextReset(outOfTransactionMemoryContext);

		LightSleep(1000);
	}
	PG_RETURN_VOID();
}


/*
 * pg_lake_catalog_export_worker exports the object store catalog independently
 * of the autovacuum worker. It is registered by the 3.6 upgrade script, but
 * exits without asking for a restart when the catalog is disabled.
 * pg_lake_iceberg.enable_object_store_catalog is a postmaster setting, so a
 * worker that finds it off cannot see it turn on later, and leaving the process
 * slot free for good is better than waking up to re-read the setting.
 */
Datum
pg_lake_catalog_export_worker(PG_FUNCTION_ARGS)
{
	if (!EnableObjectStoreCatalog)
		PG_RETURN_INT32(0);

	pgstat_report_appname("pg_lake catalog export");
	set_ps_display(psprintf("(pg_lake catalog export for database %d)",
							MyDatabaseId));

	InitObjectStoreCatalog();

	/*
	 * The cleanup can fail when pgduck_server is not up yet, and every export
	 * fails until it succeeds, so retry it until it does. The prefix can
	 * change on a config reload, so remember the prefix the cleanup last
	 * completed for ("" when unset) and run it again when that changes. The
	 * pointer is set inside PG_TRY, so it must be volatile to keep its value
	 * after an error.
	 */
	char	   *volatile legacyCatalogCleanupPrefix = NULL;

	while (true)
	{
		const char *currentPrefix =
			ObjectStoreCatalogLocationPrefix ? ObjectStoreCatalogLocationPrefix : "";

		if (legacyCatalogCleanupPrefix == NULL ||
			strcmp(legacyCatalogCleanupPrefix, currentPrefix) != 0)
		{
			START_TRANSACTION();
			{
				RemoveLegacyAzureObjectStoreCatalog();

				char	   *completedPrefix = MemoryContextStrdup(TopMemoryContext,
																  currentPrefix);

				if (legacyCatalogCleanupPrefix != NULL)
					pfree(legacyCatalogCleanupPrefix);
				legacyCatalogCleanupPrefix = completedPrefix;
			}
			END_TRANSACTION_NO_THROW(WARNING);
		}

		START_TRANSACTION();
		{
			ExportIcebergCatalogIfNeeded();
		}
		END_TRANSACTION_NO_THROW(WARNING);

		LightSleep(1000);
	}

	PG_RETURN_INT32(0);
}


/*
 * ApplyAutovacuumLockTimeout bounds how long any lock wait in this worker can
* last, by setting lock_timeout from pg_lake_iceberg.autovacuum_lock_timeout.
*
* The advisory lock that CompactDataFiles and CompactMetadata take is held for
* the duration of a writing transaction, so a single long-running INSERT can
* block the worker for as long as it runs. That is worse than it sounds: a
* blocked worker keeps its snapshot, which pins the transaction horizon and
* stops heap dead-tuple cleanup for the whole database, not just for the iceberg
* table it was trying to vacuum.
*
* On timeout the lock wait fails with ERRCODE_LOCK_NOT_AVAILABLE, which the
* per-stage PG_CATCH in VacuumCompactDataFiles and VacuumCompactMetadata reports
* as a WARNING before moving on, so the worker gives up on the contended table
* and keeps going instead of waiting the writer out. A genuine cancellation
* uses ERRCODE_QUERY_CANCELED and still propagates.
*
* This is applied on every iteration rather than once at worker startup so that
* a SIGHUP takes effect. The PGC_S_OVERRIDE source is what makes the value stick:
* set_config_option treats anything at or below that source as a new default and
* so never pushes the old value onto the GUC stack, which means an aborted vacuum
* cycle cannot roll it back. It also outranks postgresql.conf, so a cluster-wide
* lock_timeout does not leak into the worker.
*/
static void
ApplyAutovacuumLockTimeout(void)
{
	char		lockTimeout[16];

	snprintf(lockTimeout, sizeof(lockTimeout), "%d", IcebergAutovacuumLockTimeout);

	SetConfigOption("lock_timeout", lockTimeout, PGC_USERSET, PGC_S_OVERRIDE);
}


/*
* PgLakeIcebergVacuumForTables is the work-horse function for auto-vacuuming.
* It is called by pg_lake_iceberg_vacuum.
*
* The memory context `outOfTransactionMemoryContext` is used to allocate memory
* that needs to persist across the multiple transactions opened and closed
* by VACUUM. This ensures that certain data lives longer than the individual
* transactions.
*
* We also pass `firstLoop` to the function to determine if we should log a warning
* for read-only tables.
*/
static void
PgLakeIcebergVacuumForTables(MemoryContext outOfTransactionMemoryContext,
							 bool firstLoop)
{
	MemoryContext oldctx = MemoryContextSwitchTo(outOfTransactionMemoryContext);
	List	   *relationIdList = GetAllInternalIcebergRelationIds();

	List	   *vacuumRelationIdList = GetAutoVacuumEnabledTables(relationIdList);

	MemoryContextSwitchTo(oldctx);

	/*
	 * Ahead of the per-table loop: these are the rows no per-table pass
	 * claims, nothing below depends on them being gone, and the drain can run
	 * for minutes, so an error it raises rather than handles takes the rest
	 * of the pass with it. Going first makes the drain the part of a cycle
	 * most likely to complete.
	 */
	VacuumRemoveDroppedTableFiles();

	foreach_oid(relationId, vacuumRelationIdList)
	{
		/* vacuum the iceberg table */
		PgLakeIcebergVacuumForRelation(relationId, firstLoop);

		/*
		 * This loop could take a long time, so we check for interrupts on
		 * each iteration.
		 */
		CHECK_FOR_INTERRUPTS();
	}

	/* after the loop, so it also removes what the loop just queued */
	VacuumRemoveQueuedFilesForTables(vacuumRelationIdList,
									 outOfTransactionMemoryContext);
}


/*
* PgLakeIcebergRemoveFilesForTables runs the file removal stages of VACUUM, and
* only those, for every table autovacuum covers plus the tables that were
* dropped. The autovacuum worker uses it to work off a backlog that a previous
* pass left behind (see VacuumStoppedWithFilesQueued) without pulling the other
* stages forward with it.
*/
static void
PgLakeIcebergRemoveFilesForTables(MemoryContext outOfTransactionMemoryContext)
{
	MemoryContext oldctx = MemoryContextSwitchTo(outOfTransactionMemoryContext);
	List	   *relationIdList = GetAllInternalIcebergRelationIds();

	List	   *vacuumRelationIdList = GetAutoVacuumEnabledTables(relationIdList);

	MemoryContextSwitchTo(oldctx);

	bool		isFull = false;
	bool		isVerbose = false;

	/* first, for the same reasons as in PgLakeIcebergVacuumForTables */
	VacuumRemoveDroppedTableFiles();

	VacuumRemoveQueuedFilesForTables(vacuumRelationIdList,
									 outOfTransactionMemoryContext);

	foreach_oid(relationId, vacuumRelationIdList)
	{
		if (!ActiveSnapshotSet())
			PushActiveSnapshot(GetTransactionSnapshot());

		if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relationId)))
		{
			/*
			 * Table dropped since we built the list. Whatever it left queued
			 * is claimed by the next cycle's VacuumRemoveDroppedTableFiles.
			 */
			continue;
		}

		if (IsReadOnlyIcebergTable(relationId))
		{
			/*
			 * Read-only tables are skipped by the regular cycle too, which
			 * already warned about them.
			 */
			continue;
		}

		VacuumRemoveInProgressFiles(relationId, isFull, isVerbose);

		/*
		 * This loop could take a long time, so we check for interrupts on
		 * each iteration.
		 */
		CHECK_FOR_INTERRUPTS();
	}
}


/*
* VacuumRegisterMissingFieldsForAllTables is a utility function that registers
* missing fields for all iceberg tables.
*/
static void
VacuumRegisterMissingFieldsForAllTables(MemoryContext outOfTransactionMemoryContext)
{
	MemoryContext oldctx = MemoryContextSwitchTo(outOfTransactionMemoryContext);
	List	   *relationIdList = GetAllInternalIcebergRelationIds();

	MemoryContextSwitchTo(oldctx);

	foreach_oid(relationId, relationIdList)
	{
		/* vacuum the iceberg table */
		VacuumRegisterMissingFields(relationId);

		/*
		 * This loop could take a long time, so we check for interrupts on
		 * each iteration.
		 */
		CHECK_FOR_INTERRUPTS();
	}
}


/*
* PgLakeIcebergVacuumForRelation is the work-horse function for auto-vacuuming
* per iceberg table. It is called by pg_lake_iceberg_vacuum.
*/
static void
PgLakeIcebergVacuumForRelation(Oid relationId, bool firstLoop)
{
	if (!ActiveSnapshotSet())
		PushActiveSnapshot(GetTransactionSnapshot());

	TimestampTz startTime = GetCurrentTimestamp();

	if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relationId)))
	{
		/* table dropped */
		return;
	}

	if (IsReadOnlyIcebergTable(relationId))
	{
		/*
		 * Only warn for the first loop, always let other tables VACUUMed.
		 */
		if (firstLoop)
		{
			ereport(WARNING,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("skipping autovacuum for iceberg table \"%s\" "
							"as it is read-only", get_rel_name(relationId))));
		}

		/* table read-only */
		return;
	}

	bool		isFull = false;
	bool		isVerbose = false;

	/* main VACUUM logic for the iceberg table */
	VacuumTableInSeparateXacts(relationId, isFull, isVerbose,
							    /* isAutoVacuum */ true);

	TimestampTz endTime = GetCurrentTimestamp();

	if (IcebergAutovacuumLogMinDuration != -1 &&
		TimestampDifferenceExceeds(startTime, endTime, IcebergAutovacuumLogMinDuration))
	{
		long		secs_dur;
		int			usecs_dur;

		TimestampDifference(startTime, endTime, &secs_dur, &usecs_dur);

		ereport(LOG, (errmsg("Vacuuming iceberg table %s on "
							 "database %s took %ld.%06d s",
							 GetQualifiedRelationName(relationId),
							 get_database_name(MyDatabaseId),
							 secs_dur, usecs_dur)));
	}
}


/*
* GetAutoVacuumEnabledTables returns a list of relation ids that have autovacuum
* enabled.
*/
static List *
GetAutoVacuumEnabledTables(List *relationIdList)
{
	List	   *filteredRelationIdList = NIL;

	foreach_oid(relationId, relationIdList)
	{
		/* the catalog maintains them, see IsManagedHorizonCatalogTable */
		if (IsAutoVacuumEnabled(relationId) && !IsManagedHorizonCatalogTable(relationId))
		{
			filteredRelationIdList = lappend_oid(filteredRelationIdList, relationId);
		}
	}

	return filteredRelationIdList;
}

/*
 * IsAutoVacuumEnabled returns whether the given iceberg table has autovacuum
 * enabled.
 */
static bool
IsAutoVacuumEnabled(Oid relationId)
{
	ForeignTable *foreignTable = GetForeignTable(relationId);
	List	   *options = foreignTable->options;
	DefElem    *autoVacuumOption = GetOption(options, "autovacuum_enabled");

	return autoVacuumOption != NULL ? defGetBoolean(autoVacuumOption) : true;
}

/*
 * IsAutoVacuumCompactDataFilesEnabled returns whether the autovacuum worker
 * should compact data files for the given iceberg table.  When false, the
 * autovacuum worker still runs every other vacuum stage (manifest merge,
 * deletion-queue drain, orphan-file cleanup, field-id backfill); only the
 * data-file rewrite is skipped.
 *
 * This option is consulted only on the autovacuum path.  Manual
 * VACUUM (ICEBERG) tbl always compacts, mirroring the behavior of the
 * heap-level autovacuum_enabled storage parameter.
 */
static bool
IsAutoVacuumCompactDataFilesEnabled(Oid relationId)
{
	ForeignTable *foreignTable = GetForeignTable(relationId);
	List	   *options = foreignTable->options;
	DefElem    *opt = GetOption(options, "autovacuum_compact_data_files");

	return opt != NULL ? defGetBoolean(opt) : true;
}

/*
 * ProcessVacuumPgLakeTable is a utility statement handler for handling
 * VACUUM statements on pg_lake tables
 */
bool
ProcessVacuumPgLakeTable(ProcessUtilityParams * params, void *arg)
{
	PlannedStmt *plannedStmt = params->plannedStmt;

	if (!IsA(plannedStmt->utilityStmt, VacuumStmt))
	{
		/* not a vacuum */
		return false;
	}

	VacuumStmt *vacuumStmt =
		(VacuumStmt *) plannedStmt->utilityStmt;

	if (!vacuumStmt->is_vacuumcmd)
	{
		/* we do not have special logic for plain ANALYZE */
		return false;
	}

	/* append all pg_lake_iceberg tables if pg_lake_iceberg flag is used */
	bool		hasIcebergFlag = ProcessVacuumPgLakeIcebergFlag(vacuumStmt);

	if (!hasIcebergFlag && !IsVacuumLakeTable(vacuumStmt))
	{
		/* not a lake table */
		return false;
	}

	VacuumLakeTables(params);

	if (hasIcebergFlag)
	{
		VacuumDroppedPgLakeIcebergTables(vacuumStmt);
	}

	return true;
}


/*
* We introduce a new VACUUM option, "iceberg", which will vacuum all
* pg_lake_iceberg tables.
* We do not let the users to specify a list of relations when
* using this option.
* We return true if the option is used, false otherwise.
*/
static bool
ProcessVacuumPgLakeIcebergFlag(VacuumStmt *vacuumStmt)
{
	foreach_ptr(DefElem, opt, vacuumStmt->options)
	{
		if (strcmp(opt->defname, PG_LAKE_ICEBERG_VACUUM_FLAG) == 0)
		{
			if (vacuumStmt->rels != NIL)
			{
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("VACUUM (ICEBERG) does not accept a list of relations"),
						 errhint("Use VACUUM (ICEBERG) without any relation. The command "
								 "will vacuum all iceberg tables.")));
			}

			/* now, first remove the pg_lake_iceberg option */
			vacuumStmt->options = list_delete_ptr(vacuumStmt->options, opt);

			/* now, add all pg_lake_iceberg tables to vacuumStmt->rels */
			List	   *relationIdList = GetAllInternalIcebergRelationIds();

			foreach_oid(relationId, relationIdList)
			{
				RangeVar   *rv = makeRangeVar(get_namespace_name(get_rel_namespace(relationId)),
											  get_rel_name(relationId), -1);
				VacuumRelation *vacuumRel = makeVacuumRelation(rv, relationId, NIL);

				vacuumStmt->rels = lappend(vacuumStmt->rels, vacuumRel);
			}

			/* we are done, we don't care about the remaining VACUUM options */
			return true;
		}
	}

	return false;
}


/*
 * IsVacuumLakeTable returns whether the given CREATE FOREIGN TABLE statement
 * will create a lake table.
 */
static bool
IsVacuumLakeTable(VacuumStmt *vacuumStmt)
{
	ListCell   *relationCell = NULL;

	foreach(relationCell, vacuumStmt->rels)
	{
		VacuumRelation *vacuumRel = lfirst(relationCell);
		bool		missingOk = true;
		Oid			relationId = RangeVarGetRelid(vacuumRel->relation, NoLock, missingOk);

		if (IsAnyLakeForeignTableById(relationId))
			return true;
		else if (get_rel_relkind(relationId) == RELKIND_PARTITIONED_TABLE)
			return GetPgLakePartitionIds(relationId) != NIL;
	}

	return false;
}


/*
 * VacuumLakeTables performs a vacuum in lake
 * tables and then proceeds with regular VACUUM for the remaining tables.
 */
static void
VacuumLakeTables(ProcessUtilityParams * utilityParams)
{
	Assert(IsA(utilityParams->plannedStmt->utilityStmt, VacuumStmt));
	VacuumStmt *vacuumStmt = (VacuumStmt *) utilityParams->plannedStmt->utilityStmt;

	/* what we do in VACUUM cannot be rollbacked, so prevent tx block */
	bool		isTopLevel = (utilityParams->context == PROCESS_UTILITY_TOPLEVEL);

	PreventInTransactionBlock(isTopLevel, "VACUUM");

	List	   *regularTables = NIL;
	ListCell   *relationCell = NULL;

	DefElem    *fullOption = GetOption(vacuumStmt->options, "full");
	bool		isFull = fullOption != NULL ? defGetBoolean(fullOption) : false;
	DefElem    *verboseOption = GetOption(vacuumStmt->options, "verbose");
	bool		isVerbose = verboseOption != NULL ? defGetBoolean(verboseOption) : false;
	DefElem    *analyzeOption = GetOption(vacuumStmt->options, "analyze");
	bool		isAnalyze = analyzeOption != NULL ? defGetBoolean(analyzeOption) : false;

	List	   *compactionCandidates = NIL;

	/* create a memory context that survives across transactions */
	MemoryContext vacuumContext = AllocSetContextCreate(PortalContext,
														"pg_lake Vacuum",
														ALLOCSET_DEFAULT_SIZES);

	MemoryContext oldContext = MemoryContextSwitchTo(vacuumContext);

	/*
	 * Create a modifiable copy that we can still pass to ProcessUtility after
	 * running some transactions.
	 */
	vacuumStmt = (VacuumStmt *) CopyUtilityStmt(utilityParams);

	foreach(relationCell, vacuumStmt->rels)
	{
		VacuumRelation *vacuumRel = lfirst(relationCell);
		bool		missingOk = true;
		Oid			relationId = RangeVarGetRelid(vacuumRel->relation, NoLock, missingOk);

		if (IsAnyLakeForeignTableById(relationId))
		{
			if (vacuumRel->va_cols && !isAnalyze)
			{
				/* match the postgres error for vacuuming column names */
				ereport(ERROR, (errmsg("ANALYZE option must be specified when a column list is provided")));
			}

			/* vacuum the table only if we're the owner */
			if (object_ownercheck(RelationRelationId, relationId, GetUserId()) ||
				object_ownercheck(DatabaseRelationId, MyDatabaseId, GetUserId()))
			{
				compactionCandidates = lappend_oid(compactionCandidates, relationId);
			}
			else
			{
				ereport(WARNING, (errmsg("permission denied to vacuum \"%s\", skipping it",
										 get_rel_name(relationId))));
			}

			continue;
		}

		if (get_rel_relkind(relationId) == RELKIND_PARTITIONED_TABLE)
		{
			List	   *partitionRels = GetPgLakePartitionIds(relationId);

			compactionCandidates = list_concat(compactionCandidates, partitionRels);

			/*
			 * We still preserve the partitioned table in the regular list, as
			 * it may have other children, though this might result in some
			 * warnings.
			 */
		}

		regularTables = lappend(regularTables, vacuumRel);
	}

	MemoryContextSwitchTo(oldContext);

	/* do not include foreign tables in regular VACUUM */
	vacuumStmt->rels = regularTables;

	/* run regular vacuum, unless we removed all the tables */
	if (regularTables != NIL)
		PgLakeCommonParentProcessUtility(utilityParams);

	/* do compaction */
	ListCell   *relationIdCell = NULL;

	foreach(relationIdCell, compactionCandidates)
	{
		Oid			relationId = lfirst_oid(relationIdCell);

		/* skip read only lake tables */
		if (!IsWritablePgLakeTable(relationId) && !IsWritableIcebergTable(relationId))
		{
			ereport(WARNING,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("lake table \"%s\" is read-only", get_rel_name(relationId))));

			/* let other tables VACUUMed */
			continue;
		}

		if (IsManagedHorizonCatalogTable(relationId))
		{
			ereport(WARNING,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("skipping vacuum for iceberg table \"%s\" as its catalog "
							"maintains it", get_rel_name(relationId))));
			continue;
		}

		VacuumTableInSeparateXacts(relationId, isFull, isVerbose,
								    /* isAutoVacuum */ false);
	}
}


/*
 * GetPgLakePartitionIds returns the children or other descendants
 * of the given relation that are lake tables.
 */
static List *
GetPgLakePartitionIds(Oid relationId)
{
	List	   *inheritors = find_all_inheritors(relationId, NoLock, NULL);
	ListCell   *inheritorCell = NULL;

	List	   *lakeInheritors = NIL;

	foreach(inheritorCell, inheritors)
	{
		Oid			childId = lfirst_oid(inheritorCell);

		if (IsAnyLakeForeignTableById(childId))
			lakeInheritors = lappend_oid(lakeInheritors, childId);
	}

	return lakeInheritors;
}


/*
 * VacuumTableInSeparateXacts repeatedly tries to compact the table
 * until there is nothing to compact. After each compaction operation,
 * we commit the preceding transaction to release locks and help forward
 * progress.
 *
 * It currently performs the following operations:
 * 1. Compact data files (only when isAutoVacuum is false, or when the
 *    autovacuum_compact_data_files table option is true; default true)
 * 2. Expire old snapshots & merge manifests
 * 3. Remove unreferenced files (autovacuum leaves the deletion queue to
 *    VacuumRemoveQueuedFilesForTables)
 * 4. For pre-2.1 tables, register fields in field_id_mappings
 *
 * isAutoVacuum identifies whether the caller is the pg_lake autovacuum
 * worker.  Only the autovacuum path consults the
 * autovacuum_compact_data_files table option; manual VACUUM (ICEBERG) tbl
 * always compacts data files (matching the semantics of PostgreSQL's
 * autovacuum_enabled storage parameter for heap tables).
 */
static void
VacuumTableInSeparateXacts(Oid relationId, bool isFull, bool isVerbose,
						   bool isAutoVacuum)
{
	bool		compactDataFiles =
		!isAutoVacuum || IsAutoVacuumCompactDataFilesEnabled(relationId);

	if (compactDataFiles)
		VacuumCompactDataFiles(relationId, isFull, isVerbose);

	VacuumCompactMetadata(relationId, isVerbose);

	/* autovacuum removes the queued files of all its tables at once */
	if (!isAutoVacuum)
	{
		/* PortalContext outlives the commits the drain makes */
		MemoryContext oldContext = MemoryContextSwitchTo(PortalContext);
		List	   *relationIdList = list_make1_oid(relationId);

		MemoryContextSwitchTo(oldContext);

		VacuumRemoveDeletionQueueRecords(relationIdList, isFull, isVerbose);
	}

	VacuumRemoveInProgressFiles(relationId, isFull, isVerbose);
	VacuumRegisterMissingFields(relationId);
}


/*
 * VacuumCompactDataFiles compacts data files for the given relation.
 *
 * A round that fails while compacting a partition leaves that partition out
 * of the remaining rounds, so partitions that cannot be compacted do not keep
 * the others from being compacted. A failure before a round picks a
 * partition, or after it compacted one, would recur in every round, so we
 * stop.
 */
static void
VacuumCompactDataFiles(Oid relationId, bool isFull, bool isVerbose)
{
	volatile bool continueCompaction = false;
	int			compactionCount = 0;
	CompactionStats runStats = {0};
	uint64		failedPartitionKeys[MAX_SKIPPED_COMPACTION_PARTITIONS];
	int			failedPartitionCount = 0;

	/*
	 * Compact files that are created before VACUUM starts. We do this because
	 * compaction happens in multiple iterations, and on each iteration we
	 * process certain number of files. If we do not eliminate the files that
	 * are created before the VACUUM starts, VACUUM may take very long time to
	 * finish. That's not wrong, but we want to make sure that VACUUM finishes
	 * in a reasonable time and wait until more data files are available for
	 * compaction.
	 *
	 * We prefer to use the transaction start time instead of the current time
	 * because otherwise files created during the compaction may be modified
	 * in the same VACUUM.
	 */
	TimestampTz compactionStartTime = GetCurrentTransactionStartTimestamp();

	do
	{
		INJECTION_POINT_COMPAT("compact-files-before-snapshot");

		if (!ActiveSnapshotSet())
			PushActiveSnapshot(GetTransactionSnapshot());

		INJECTION_POINT_COMPAT("compact-files-after-snapshot");

		MemoryContext savedContext = CurrentMemoryContext;

		/*
		 * The round counts the files it is about to rewrite before reading
		 * them, so the counts join the summary only once the round's changes
		 * are kept.
		 */
		CompactionStats roundStats = {0};
		volatile bool roundSucceeded = false;

		/*
		 * The round sets the partition it picks from inside PG_TRY, and a
		 * local would be indeterminate in PG_CATCH after a failure.
		 */
		CompactionPartition *roundPartition = palloc0(sizeof(CompactionPartition));

		/*
		 * We may need to rollback the initial state of the database in case
		 * of rollback.
		 */
		BeginInternalSubTransaction(NULL);

		INJECTION_POINT_COMPAT("compact-files-before-try");

		PG_TRY();
		{
			INJECTION_POINT_COMPAT("compact-files-before-compact");

			/* do compaction */
			continueCompaction = CompactDataFiles(relationId, compactionStartTime,
												  isFull, isVerbose, &roundStats,
												  failedPartitionKeys, failedPartitionCount,
												  roundPartition);

			VacuumConsumeTrackedIcebergMetadataChanges(isVerbose);

			INJECTION_POINT_COMPAT("compact-files-after-compact");

			ReleaseCurrentSubTransaction();
			roundSucceeded = true;

			INJECTION_POINT_COMPAT("compact-files-after-tx");
		}
		PG_CATCH();
		{
			MemoryContextSwitchTo(savedContext);
			ErrorData  *edata = CopyErrorData();

			FlushErrorState();

			RollbackAndReleaseCurrentSubTransaction();

			ResetTrackedIcebergMetadataOperation();
			ResetRestCatalogRequests();

			/*
			 * Name the table in the demoted error, unless it was dropped
			 * meanwhile. GetQualifiedRelationName would raise an error of its
			 * own in that case.
			 */
			char	   *relationName = get_rel_name(relationId);
			char	   *schemaName = get_namespace_name(get_rel_namespace(relationId));

			if (relationName != NULL && schemaName != NULL)
			{
				char	   *compactionContext =
					psprintf("compacting iceberg table %s",
							 quote_qualified_identifier(schemaName, relationName));

				edata->context = edata->context != NULL
					? psprintf("%s\n%s", edata->context, compactionContext)
					: compactionContext;
			}

			/* continue unless it was a cancellation */
			if (edata->sqlerrcode != ERRCODE_QUERY_CANCELED)
				edata->elevel = WARNING;

			ThrowErrorData(edata);

			if (roundPartition->compacting)
				failedPartitionKeys[failedPartitionCount++] = roundPartition->key;

			continueCompaction = roundPartition->compacting &&
				failedPartitionCount < MAX_SKIPPED_COMPACTION_PARTITIONS;
		}
		PG_END_TRY();

		if (roundSucceeded)
			AddCompactionStats(&runStats, &roundStats);

		/* rotate into a new transaction to release locks and save progress */
		PopActiveSnapshot();
		CommitTransactionCommand();
		StartTransactionCommand();
		compactionCount++;
	}
	while (continueCompaction && compactionCount < MaxCompactionsPerVacuum);

	if (runStats.filesRemoved > 0 || runStats.filesAdded > 0)
	{
		char	   *positionDeleteSuffix = runStats.positionDeletedRowsResolved > 0
			? psprintf(", resolved " INT64_FORMAT " position-deleted rows",
					   runStats.positionDeletedRowsResolved)
			: "";

		/*
		 * The compaction loop leaves the transaction without an active
		 * snapshot, so push one for the read-only catalog query below.  A
		 * regular backend running manual VACUUM is carried by its portal
		 * snapshot, but the autovacuum worker has neither portal nor active
		 * snapshot and would otherwise error out of the whole vacuum cycle.
		 */
		bool		pushedSnapshot = false;

		if (!ActiveSnapshotSet())
		{
			PushActiveSnapshot(GetTransactionSnapshot());
			pushedSnapshot = true;
		}

		int64		tableSize = 0;
		int64		fileCount = 0;
		int64		liveRowCount = 0;

		GetTableFileStatsFromCatalog(relationId, &tableSize, &fileCount, &liveRowCount);

		if (pushedSnapshot)
			PopActiveSnapshot();

		ereport(LOG,
				(errmsg("pg_lake: compacted iceberg table %s: "
						"rewrote " INT64_FORMAT " files (" INT64_FORMAT " bytes, " INT64_FORMAT " rows) "
						"into " INT64_FORMAT " files (" INT64_FORMAT " bytes, " INT64_FORMAT " rows)%s; "
						"table is now " INT64_FORMAT " bytes across " INT64_FORMAT " files (" INT64_FORMAT " rows)",
						GetQualifiedRelationName(relationId),
						runStats.filesRemoved, runStats.bytesRemoved, runStats.rowsRemoved,
						runStats.filesAdded, runStats.bytesAdded, runStats.rowsAdded,
						positionDeleteSuffix,
						tableSize, fileCount, liveRowCount)));
	}
}


/*
 * AddCompactionStats adds the counts of one compaction round to the totals.
 */
static void
AddCompactionStats(CompactionStats * total, CompactionStats * round)
{
	total->filesRemoved += round->filesRemoved;
	total->bytesRemoved += round->bytesRemoved;
	total->rowsRemoved += round->rowsRemoved;
	total->filesAdded += round->filesAdded;
	total->bytesAdded += round->bytesAdded;
	total->rowsAdded += round->rowsAdded;
	total->positionDeletedRowsResolved += round->positionDeletedRowsResolved;
}


/*
 * VacuumCompactMetadata first applies the snapshot retention policy, then it records the
 * files that are not referenced by any snapshot.
 *
 * It also merges manifests if needed.
 */
static void
VacuumCompactMetadata(Oid relationId, bool isVerbose)
{
	if (!ActiveSnapshotSet())
		PushActiveSnapshot(GetTransactionSnapshot());

	PgLakeTableType tableType = GetPgLakeTableType(relationId);

	if (tableType != PG_LAKE_ICEBERG_TABLE_TYPE)
	{
		return;
	}

	MemoryContext savedContext = CurrentMemoryContext;

	/*
	 * We may need to rollback the initial state of the database in case of
	 * rollback.
	 */
	BeginInternalSubTransaction(NULL);

	PG_TRY();
	{
		INJECTION_POINT_COMPAT("expire-snapshots");

		CompactMetadata(relationId, isVerbose);

		VacuumConsumeTrackedIcebergMetadataChanges(isVerbose);

		ReleaseCurrentSubTransaction();
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(savedContext);
		ErrorData  *edata = CopyErrorData();

		FlushErrorState();

		RollbackAndReleaseCurrentSubTransaction();

		ResetTrackedIcebergMetadataOperation();
		ResetRestCatalogRequests();

		/* continue unless it was a cancellation */
		if (edata->sqlerrcode != ERRCODE_QUERY_CANCELED)
			edata->elevel = WARNING;

		ThrowErrorData(edata);
	}
	PG_END_TRY();

	/* rotate into a new transaction to release locks and save progress */
	PopActiveSnapshot();
	CommitTransactionCommand();
	StartTransactionCommand();
}


/*
* VacuumDroppedPgLakeIcebergTables removes the deletion queue records for
* dropped pg_lake_iceberg tables.
*/
static void
VacuumDroppedPgLakeIcebergTables(VacuumStmt *vacuumStmt)
{
	DefElem    *fullOption = GetOption(vacuumStmt->options, "full");
	bool		isFull = fullOption != NULL ? defGetBoolean(fullOption) : false;
	DefElem    *verboseOption = GetOption(vacuumStmt->options, "verbose");
	bool		isVerbose = verboseOption != NULL ? defGetBoolean(verboseOption) : false;

	VacuumRemoveDeletionQueueRecords(NIL, isFull, isVerbose);
	VacuumRemoveInProgressFiles(InvalidOid, isFull, isVerbose);
}


/*
* VacuumRemoveDroppedTableFiles removes the queued files of tables that no
* longer exist. The autovacuum worker calls it ahead of the per-table passes,
* which cannot reach those rows: a row for a dropped table points at an oid
* that is gone from pg_class, so it is only claimed by the InvalidOid pass.
* Without this, a dropped table would keep its files (and its share of the
* queue, which every other drain has to page through) until someone ran
* VACUUM (ICEBERG) by hand.
*
* Only the deletion queue is drained here. The in-progress file cleanup for
* dropped tables works off an empty location prefix, so it covers every table
* rather than the dropped ones, and it stays with the manual command.
*/
static void
VacuumRemoveDroppedTableFiles(void)
{
	bool		isFull = false;
	bool		isVerbose = false;

	VacuumRemoveDeletionQueueRecords(NIL, isFull, isVerbose);
}


/*
 * VacuumRemoveQueuedFilesForTables removes the queued files of the tables
 * autovacuum covers. Draining them together lets one object-store request
 * remove up to FILE_DELETION_BATCH_SIZE files of any of them, where a drain
 * per table costs at least one request for every table with files queued.
 *
 * A failed removal cannot be traced back to a table, so after one each table
 * is drained on its own, as before, and only the table that fails stops.
 */
static void
VacuumRemoveQueuedFilesForTables(List *relationIdList,
								 MemoryContext outOfTransactionMemoryContext)
{
	bool		isFull = false;
	bool		isVerbose = false;
	List	   *drainRelationIdList = NIL;

	if (!ActiveSnapshotSet())
		PushActiveSnapshot(GetTransactionSnapshot());

	MemoryContext oldContext = MemoryContextSwitchTo(outOfTransactionMemoryContext);

	foreach_oid(relationId, relationIdList)
	{
		/* a table dropped since is left to VacuumRemoveDroppedTableFiles */
		if (!SearchSysCacheExists1(RELOID, ObjectIdGetDatum(relationId)))
			continue;

		/* read-only tables do not own the files they read */
		if (IsReadOnlyIcebergTable(relationId))
			continue;

		drainRelationIdList = lappend_oid(drainRelationIdList, relationId);
	}

	MemoryContextSwitchTo(oldContext);

	if (drainRelationIdList == NIL)
		return;

	if (!VacuumRemoveDeletionQueueRecords(drainRelationIdList, isFull, isVerbose))
		return;

	foreach_oid(relationId, drainRelationIdList)
	{
		oldContext = MemoryContextSwitchTo(outOfTransactionMemoryContext);
		List	   *tableRelationIdList = list_make1_oid(relationId);

		MemoryContextSwitchTo(oldContext);

		VacuumRemoveDeletionQueueRecords(tableRelationIdList, isFull, isVerbose);

		CHECK_FOR_INTERRUPTS();
	}
}


/*
* Looping until we have removed the maximum number of files per vacuum
* or until there are no more files to remove.
*
* When isFull is true, we remove all cleanup records.
*
* The queued files of all tables in relationIdList are removed together, and
* NIL means the tables that were dropped. The list is read on every pass, so
* it has to outlive the transactions this commits. Returns whether a pass
* failed to remove a file or raised an error.
*/
static bool
VacuumRemoveDeletionQueueRecords(List *relationIdList, bool isFull, bool isVerbose)
{
	/*
	 * Files this VACUUM removed, and what it has spent of its per-vacuum
	 * budget. The two only differ for a pass that resolved dropped-table
	 * metadata: such a pass removes nothing but converts rows that the next
	 * pass deletes, so it is charged a unit of budget to keep this loop
	 * finite without showing up in the count we report.
	 */
	volatile int totalFilesRemoved = 0;
	volatile int budgetSpent = 0;
	volatile bool removalFailed = false;

	volatile bool hasRemainingFiles = true;
	MemoryContext savedContext = CurrentMemoryContext;

	do
	{
		if (!ActiveSnapshotSet())
			PushActiveSnapshot(GetTransactionSnapshot());

		/*
		 * We may need to rollback the initial state of the database in case
		 * of rollback.
		 */
		BeginInternalSubTransaction(NULL);

		List	   *deletionQueueRecords = NIL;

		PG_TRY();
		{
			INJECTION_POINT_COMPAT("deletion-queue");

			/*
			 * Claim no more rows than this VACUUM has left in its budget. A
			 * drain pass claims up to PER_LOOP_FILE_CLEANUP_LIMIT rows, which
			 * is well above MaxFileRemovalsPerVacuum's smaller settings, and
			 * the loop condition below can only be checked once a pass has
			 * already deleted what it claimed.
			 */
			int			remainingBudget = MaxFileRemovalsPerVacuum - budgetSpent;

			/* do cleanup */
			deletionQueueRecords = GetDeletionQueueRecords(relationIdList, isFull,
														   remainingBudget);

			int			filesRemoved = 0;
			bool		madeProgress = RemoveDeletionQueueRecords(deletionQueueRecords,
																  isVerbose,
																  &filesRemoved);

			/*
			 * Charge the budget for what came off the queue, not for what was
			 * claimed. Charging claims would let a block of rows that failed
			 * spend the whole budget without removing anything, take the loop
			 * to its limit, and leave the worker thinking it stopped
			 * mid-progress, so it would come straight back and try the same
			 * rows again.
			 *
			 * A pass that removed nothing but resolved dropped-table metadata
			 * did make progress, so it is charged one to keep the loop
			 * finite.
			 */
			totalFilesRemoved += filesRemoved;
			budgetSpent += (filesRemoved > 0) ? filesRemoved : (madeProgress ? 1 : 0);

			hasRemainingFiles = madeProgress;

			/* rows were claimed, so no progress means a removal failed */
			if (deletionQueueRecords != NIL && !madeProgress)
				removalFailed = true;

			VacuumConsumeTrackedIcebergMetadataChanges(isVerbose);

			ReleaseCurrentSubTransaction();
		}
		PG_CATCH();
		{
			MemoryContextSwitchTo(savedContext);
			ErrorData  *edata = CopyErrorData();

			FlushErrorState();

			RollbackAndReleaseCurrentSubTransaction();

			ResetTrackedIcebergMetadataOperation();
			ResetRestCatalogRequests();

			/* continue unless it was a cancellation */
			if (edata->sqlerrcode != ERRCODE_QUERY_CANCELED)
				edata->elevel = WARNING;

			ThrowErrorData(edata);

			/* do not continue in case of failure */
			hasRemainingFiles = false;
			removalFailed = true;
		}
		PG_END_TRY();

		hasRemainingFiles = hasRemainingFiles ? list_length(deletionQueueRecords) > 0 : false;

		/* rotate into a new transaction to release locks and save progress */
		PopActiveSnapshot();
		CommitTransactionCommand();
		StartTransactionCommand();
	}
	while (!isFull				/* when isFull, we'll remove all files */
		   && budgetSpent < MaxFileRemovalsPerVacuum	/* per-vacuum limit */
		   && hasRemainingFiles /* no more files to remove */ );

	if (hasRemainingFiles && budgetSpent >= MaxFileRemovalsPerVacuum)
		VacuumStoppedWithFilesQueued = true;

	if (totalFilesRemoved > 0)
	{
		if (relationIdList == NIL)
			ereport(LOG,
					(errmsg("pg_lake: expired %d files from dropped iceberg tables",
							totalFilesRemoved)));
		else if (list_length(relationIdList) == 1)
			ereport(LOG,
					(errmsg("pg_lake: expired %d files from iceberg table %s",
							totalFilesRemoved,
							GetQualifiedRelationName(linitial_oid(relationIdList)))));
		else
			ereport(LOG,
					(errmsg("pg_lake: expired %d files from iceberg tables",
							totalFilesRemoved)));
	}

	return removalFailed;
}

/*
* Looping until we have removed the maximum number of files per vacuum
* or until there are no more files to remove.
*
* When isFull is true, we remove all cleanup records.
*/
static void
VacuumRemoveInProgressFiles(Oid relationId, bool isFull, bool isVerbose)
{
	if (relationId != InvalidOid && !IsPgLakeIcebergForeignTableById(relationId))
	{
		return;
	}

	volatile int totalFilesRemoved = 0;

	volatile bool hasRemainingFiles = true;
	MemoryContext savedContext = CurrentMemoryContext;

	do
	{
		if (!ActiveSnapshotSet())
			PushActiveSnapshot(GetTransactionSnapshot());

		/*
		 * We may need to rollback the initial state of the database in case
		 * of rollback.
		 */
		BeginInternalSubTransaction(NULL);

		PG_TRY();
		{
			INJECTION_POINT_COMPAT("in-progress-files");

			/*
			 * Each pass commits, so the table can be dropped before the next
			 * one, which then has no location to look up.  Locking it first
			 * lets the check see a drop that has committed, and holds off one
			 * for the rest of the pass.  What a dropped table left is for
			 * VacuumDroppedPgLakeIcebergTables.
			 */
			if (relationId != InvalidOid)
				LockRelationOid(relationId, AccessShareLock);

			if (relationId != InvalidOid && !IsPgLakeIcebergForeignTableById(relationId))
				hasRemainingFiles = false;
			else
			{
				char	   *locationPrefix = GetMetadataLocationPrefixForRelationId(relationId);

				/*
				 * The paths live in the transaction this iteration commits
				 * below, so they are counted here rather than carried out of
				 * the pass that produced them.
				 */
				List	   *removedFiles = NIL;

				hasRemainingFiles = RemoveInProgressFiles(locationPrefix, isFull,
														  isVerbose, &removedFiles);

				/*
				 * Removals are what the budget is charged and what the
				 * summary below reports: a path whose removal failed is
				 * handed to the deletion queue, which is not a file this
				 * vacuum got rid of. A pass that failed reports no remaining
				 * files, so the loop ends there rather than carrying on
				 * through the paths behind the failure, and a pass that threw
				 * reports nothing at all, its removals having gone back with
				 * the subtransaction.
				 */
				totalFilesRemoved += list_length(removedFiles);
			}

			VacuumConsumeTrackedIcebergMetadataChanges(isVerbose);

			ReleaseCurrentSubTransaction();
		}
		PG_CATCH();
		{
			MemoryContextSwitchTo(savedContext);
			ErrorData  *edata = CopyErrorData();

			FlushErrorState();

			RollbackAndReleaseCurrentSubTransaction();

			ResetTrackedIcebergMetadataOperation();
			ResetRestCatalogRequests();

			/* continue unless it was a cancellation */
			if (edata->sqlerrcode != ERRCODE_QUERY_CANCELED)
				edata->elevel = WARNING;

			ThrowErrorData(edata);

			/* do not continue in case of failure */
			hasRemainingFiles = false;
		}
		PG_END_TRY();

		/* rotate into a new transaction to release locks and save progress */
		PopActiveSnapshot();
		CommitTransactionCommand();
		StartTransactionCommand();
	}
	while (!isFull				/* when isFull, we'll remove all files */
		   && totalFilesRemoved < MaxFileRemovalsPerVacuum	/* per-vacuum limit */
		   && hasRemainingFiles /* no more files to remove */ );

	if (hasRemainingFiles && totalFilesRemoved >= MaxFileRemovalsPerVacuum)
		VacuumStoppedWithFilesQueued = true;

	if (totalFilesRemoved > 0)
	{
		/* the table may have been dropped since the last pass */
		if (relationId != InvalidOid && IsPgLakeIcebergForeignTableById(relationId))
			ereport(LOG,
					(errmsg("pg_lake: cleaned up %d orphaned files from iceberg table %s",
							totalFilesRemoved, GetQualifiedRelationName(relationId))));
		else
			ereport(LOG,
					(errmsg("pg_lake: cleaned up %d orphaned files from dropped iceberg tables",
							totalFilesRemoved)));
	}
}


/*
* VacuumRegisterMissingFields registers the column mappings for
* the given relation.
* You'd normally do not expect this is required, but it is possible that
* the table was created before we started tracking field IDs.
* We should be able to remove this function in the future, when we have
* column mappings for all tables.
*/
static void
VacuumRegisterMissingFields(Oid relationId)
{
	if (relationId == InvalidOid)
	{
		/* nothing to do for dropped tables */
		return;
	}

	if (!IsInternalIcebergTable(relationId))
	{
		return;
	}

	MemoryContext savedContext = CurrentMemoryContext;

	if (!ActiveSnapshotSet())
		PushActiveSnapshot(GetTransactionSnapshot());

	/*
	 * We may need to rollback the initial state of the database in case of
	 * rollback.
	 */
	BeginInternalSubTransaction(NULL);

	PG_TRY();
	{
		if (GetLargestRegisteredFieldId(relationId) == INVALID_FIELD_ID)
		{
			ereport(LOG,
					(errmsg("Registering missing fields for iceberg table \"%s\"",
							GetQualifiedRelationName(relationId))));

			/*
			 * We have not already registered any fields, so this table is
			 * likely created before we started tracking field IDs.
			 */
			List	   *postgresColumnMappings =
				CreatePostgresColumnMappingsForIcebergTableFromExternalMetadata(relationId);

			RegisterPostgresColumnMappings(postgresColumnMappings);
		}

		VacuumConsumeTrackedIcebergMetadataChanges(false);

		ReleaseCurrentSubTransaction();
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(savedContext);
		ErrorData  *edata = CopyErrorData();

		FlushErrorState();

		RollbackAndReleaseCurrentSubTransaction();

		ResetTrackedIcebergMetadataOperation();
		ResetRestCatalogRequests();

		/* continue unless it was a cancellation */
		if (edata->sqlerrcode != ERRCODE_QUERY_CANCELED)
			edata->elevel = WARNING;

		ThrowErrorData(edata);

	}
	PG_END_TRY();

	/* rotate into a new transaction to release locks and save progress */
	PopActiveSnapshot();
	CommitTransactionCommand();
	StartTransactionCommand();
}


/*
* GetMetadataLocationPrefixForRelationId returns the metadata location prefix
* for the given relation. If the relationId is InvalidOid, it returns an empty
* string, which is used to remove all in-progress files.
*/
static char *
GetMetadataLocationPrefixForRelationId(Oid relationId)
{
	if (relationId == InvalidOid)
	{
		/*
		 * InvalidOid is mainly used for the dropped tables. The idea is to
		 * remove the in-progress files that are not associated with any
		 * table. We call VacuumRemoveInProgressFiles with InvalidOid when
		 * user does a VACUUM(ICEBERG). In this case, we want to remove all
		 * in-progress files. We set location to empty string.
		 *
		 * Though, there is a minor gap in our implementation. Per VACUUM on
		 * table, we only allow MaxFileRemovalsPerVacuum files to be removed.
		 *
		 * So, if a non-dropped table has more than MaxFileRemovalsPerVacuum
		 * in-progress files, we might continue removing its files here.
		 *
		 * Given MaxFileRemovalsPerVacuum is a GUC that is not exposed to the
		 * user, we are not too worried about this gap.
		 */
		return "";
	}
	else
	{
		char	   *metadataLocation = GetIcebergMetadataLocation(relationId, false);
		IcebergTableMetadata *metadata =
			ReadIcebergTableMetadataForRelation(relationId, metadataLocation);

		/* cast (const char *) to (char *) */
		return (char *) metadata->location;
	}
}


/*
 * VacuumConsumeTrackedIcebergMetadataChanges
 * Normally, Iceberg metadata changes are applied in the
 * pre-commit hook. That means for this operation they would
 * normally run inside `CommitTransactionCommand()`.
 *
 * VACUUM is treated as a special case: we don’t want it to fail
 * due to metadata errors. To simplify error handling, we apply
 * the Iceberg metadata changes here instead, where error handling
 * is more structured.
 *
 * In theory, we could rely on the pre-commit hook alone. But
 * since error handling is more difficult there than here, keep
 * this in mind before removing this logic.
*/
static void
VacuumConsumeTrackedIcebergMetadataChanges(bool isVerbose)
{
	ConsumeTrackedIcebergMetadataChanges(isVerbose);
}

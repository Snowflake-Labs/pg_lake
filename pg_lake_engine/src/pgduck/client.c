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

#include <poll.h>

#include "utils/hsearch.h"
#include "miscadmin.h"
#include "libpq-fe.h"

#include "access/hash.h"
#include "access/xact.h"
#include "foreign/foreign.h"
#include "pg_lake/pgduck/client.h"
#include "pgtime.h"
#include "postmaster/bgworker.h"
#include "storage/latch.h"
#include "utils/builtins.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#include "pg_lake/util/injection_points.h"


/*
 * Milliseconds to wait to cancel an in-progress query or execute a cleanup
 * query; if it takes longer than 30 seconds to do these, we assume the
 * connection is dead.
 */
#define CONNECTION_CLEANUP_TIMEOUT	30000

static void InitializePGDuckClient(void);
static void SetupPgDuckConnectionHash(void);
static PGDuckConnection * TrackPGDuckConnection(PGconn *connection,
												const char *serverName,
												bool releaseExternalFD);

static void PGDuckClientTransactionCallback(XactEvent event, void *arg);
static void PGDuckClientSubtransactionCallback(SubXactEvent event,
											   SubTransactionId mySubid,
											   SubTransactionId parentSubid,
											   void *arg);
static uint32 ReleaseAllPGDuckConnections(SubTransactionId subTransactionId);
static void ReleasePGDuckConnectionToCache(PGDuckConnection * pgDuckConnection,
										   bool keepIfIdle);
static void CancelRunningCommandOnConnection(PGconn *conn);
static bool CancelQuery(PGconn *conn);
static bool StartCancelQuery(PGconn *conn, TimestampTz endtime);
static bool FinishCancelQuery(PGconn *conn, TimestampTz endtime, bool consume_input);
static bool WaitForLastResultWithTimeout(PGconn *conn, TimestampTz endtime,
										 PGresult **result, bool *timed_out);
typedef struct PGDuckTimeZoneEntry PGDuckTimeZoneEntry;
typedef struct QueryEngineConnectionCacheEntry QueryEngineConnectionCacheEntry;

static void SetupQueryEngineConnectionCache(void);
static void InvalidateQueryEngineConnections(Datum arg, int cacheId, uint32 hashValue);
static QueryEngineConnectionCacheEntry * GetQueryEngineConnectionCacheEntry(Oid serverId,
																			Oid userId,
																			Oid userMappingId);
static void CloseIdleQueryEngineConnections(QueryEngineConnectionCacheEntry * cacheEntry);
static void CloseInvalidatedQueryEngineConnections(void);
static bool IdleConnectionHasInput(PGconn *connection);

static void LogPGDuckErrorClass(const char *errorClass);
static void SetPGDuckTimeZone(PGDuckConnection * pgDuckConnection, Oid serverId);
static void EnsurePGDuckDefaultTimeZone(PGDuckConnection * pgDuckConnection);
static bool PGDuckTimeZoneMatchesDefault(const char *timeZoneName);
static bool TrySetPGDuckTimeZone(PGDuckConnection * pgDuckConnection,
								 const char *timeZoneName, bool readBack);
static const char *GetPGDuckTimeZoneName(void);
static PGDuckTimeZoneEntry * FindRememberedPGDuckTimeZone(Oid serverId,
														  const char *sessionZoneName);
static void RememberPGDuckTimeZone(Oid serverId, const char *sessionZoneName,
								   const char *engineZoneName);

/* query engine settings */
char	   *PgduckServerConninfo = DEFAULT_PGDUCK_SERVER_CONNINFO;
bool		LogPGDuckEngineErrors = true;
int			BackgroundWorkerQueryTimeoutMs = BACKGROUND_WORKER_QUERY_TIMEOUT_MS_DEFAULT;

/* monotonically increasing key */
static uint32 ConnectionId = 0;

/* global state */
static HTAB *PgDuckConnectionHash = NULL;
static MemoryContext PgDuckConnectionMemoryContext = NULL;
static bool IsPGDuckClientInitialized = false;

/* key of the cached connections to an external query engine */
typedef struct QueryEngineConnectionCacheKey
{
	Oid			serverId;
	Oid			userId;
}			QueryEngineConnectionCacheKey;

static QueryEngineConnectionInfo * MakeQueryEngineConnectionInfo(QueryEngineConnectionCacheKey key,
																 bool valid, bool inUse);

/* hash entry */
typedef struct PgDuckServerConnectionHashEntry
{
	uint32		key;
	SubTransactionId subTransactionId;
	PGDuckConnection pgDuckConnection;

	/* opened by ConnectToExternalQueryEngine, which reserved an fd */
	bool		releaseExternalFD;

	/*
	 * Cache that a connection to an external query engine goes back to when
	 * it is released, with an InvalidOid server if it is not kept, and the
	 * generation of the cache entry that it was opened in.
	 */
	QueryEngineConnectionCacheKey cacheKey;
	uint32		cacheGeneration;

}			PgDuckServerConnectionHashEntry;

/* a connection in the cache that no one uses */
typedef struct IdleQueryEngineConnection
{
	PGconn	   *conn;
	char	   *timeZoneName;
}			IdleQueryEngineConnection;

/*
 * Connections that a user keeps to the external query engine of a foreign
 * server, which reach it with the user mapping userMappingId.
 *
 * Connections are not shared between users, even through the PUBLIC user
 * mapping, since whether a user has to authenticate with a password depends
 * on the user.
 */
struct QueryEngineConnectionCacheEntry
{
	QueryEngineConnectionCacheKey key;
	Oid			userMappingId;
	uint32		serverHashValue;
	uint32		userMappingHashValue;

	/*
	 * The server or the user mapping changed, so the connections are closed
	 * instead of reused. Reopening the entry starts a new generation, whose
	 * connections the ones still in use from before are not part of.
	 */
	bool		invalidated;
	uint32		generation;

	List	   *idleConnections;
	int			connectionsInUse;
};

static HTAB *QueryEngineConnectionCache = NULL;

/*
 * Query engine zone to set for a session TimeZone this backend has used on a
 * query engine. A NULL engineZoneName means the engine's default TimeZone
 * already has the same meaning, so no SET is needed.
 */
struct PGDuckTimeZoneEntry
{
	/* foreign server of the query engine, or InvalidOid for pgduck_server */
	Oid			serverId;
	char	   *sessionZoneName;
	char	   *engineZoneName;
};

static List *PGDuckTimeZoneEntries = NIL;
static bool IsPGDuckDefaultTimeZoneKnown = false;
static char *PGDuckDefaultTimeZone = NULL;

/*
 * InitializePGDuckClient is called the first time we get a PGDuck connection
 * in a backend. Its primary job is to set up transaction callbacks and the
 * hash map that keeps track of the connections.
 */
static void
InitializePGDuckClient(void)
{
	if (IsPGDuckClientInitialized)
	{
		return;
	}

	RegisterXactCallback(PGDuckClientTransactionCallback, NULL);
	RegisterSubXactCallback(PGDuckClientSubtransactionCallback, NULL);

	SetupPgDuckConnectionHash();
	SetupQueryEngineConnectionCache();

	IsPGDuckClientInitialized = true;
}


/*
* SetupPgDuckConnectionHash sets up the hash table for the PGDuck connections.
* It creates the hash the first time we get a PGDuck connection in a backend.
* On subsequent calls, it does nothing.
*/
static void
SetupPgDuckConnectionHash(void)
{
	if (PgDuckConnectionHash != NULL)
		return;

	PgDuckConnectionMemoryContext = AllocSetContextCreateInternal(TopMemoryContext,
																  "PgDuck Connection Memory Context",
																  ALLOCSET_DEFAULT_MINSIZE,
																  ALLOCSET_DEFAULT_INITSIZE,
																  ALLOCSET_DEFAULT_MAXSIZE);


	HASHCTL		hashInfo;

	memset(&hashInfo, 0, sizeof(hashInfo));
	hashInfo.keysize = sizeof(uint32);
	hashInfo.entrysize = sizeof(PgDuckServerConnectionHashEntry);
	hashInfo.hash = uint32_hash;
	hashInfo.hcxt = PgDuckConnectionMemoryContext;
	uint32		hashFlags = (HASH_ELEM | HASH_FUNCTION | HASH_CONTEXT);

	PgDuckConnectionHash = hash_create("pgduck_server connection cache hash",
									   16, &hashInfo, hashFlags);
}


/*
 * SetupQueryEngineConnectionCache sets up the cache of connections to
 * external query engines, which outlive transactions, and closes them once
 * their server or user mapping changes.
 */
static void
SetupQueryEngineConnectionCache(void)
{
	HASHCTL		hashInfo;

	memset(&hashInfo, 0, sizeof(hashInfo));
	hashInfo.keysize = sizeof(QueryEngineConnectionCacheKey);
	hashInfo.entrysize = sizeof(QueryEngineConnectionCacheEntry);
	hashInfo.hcxt = PgDuckConnectionMemoryContext;

	QueryEngineConnectionCache = hash_create("query engine connection cache",
											 8, &hashInfo,
											 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	CacheRegisterSyscacheCallback(FOREIGNSERVEROID,
								  InvalidateQueryEngineConnections, (Datum) 0);
	CacheRegisterSyscacheCallback(USERMAPPINGOID,
								  InvalidateQueryEngineConnections, (Datum) 0);
}


/*
 * GetPGDuckConnection returns the main PGDuck connection.
 */
PGDuckConnection *
GetPGDuckConnection(void)
{
	char	   *errorMessage = NULL;
	PGDuckConnection *pgDuckConnection = TryGetPGDuckConnection(&errorMessage);

	if (pgDuckConnection == NULL)
	{
#ifdef USE_ASSERT_CHECKING
		ereport(ERROR, (errmsg("could not start query engine: %s", errorMessage)));
#else
		/* hide internals from users */
		ereport(ERROR, (errmsg("could not start query engine")));
#endif
	}

	return pgDuckConnection;
}


/*
 * GetPGDuckConnectionWithSessionTimeZone is like GetPGDuckConnection, but
 * also sets the connection to the session's TimeZone. It is meant for
 * connections that evaluate user expressions; file and metadata work does
 * not depend on the zone and can use GetPGDuckConnection.
 *
 * Connections are opened for each command, so reading the setting here also
 * covers SET LOCAL and cached plans.
 */
PGDuckConnection *
GetPGDuckConnectionWithSessionTimeZone(void)
{
	PGDuckConnection *pgDuckConnection = GetPGDuckConnection();

	PG_TRY();
	{
		SetPGDuckTimeZone(pgDuckConnection, InvalidOid);
	}
	PG_CATCH();
	{
		ReleasePGDuckConnection(pgDuckConnection);
		PG_RE_THROW();
	}
	PG_END_TRY();

	return pgDuckConnection;
}


/*
 * TryGetPGDuckConnection is like GetPGDuckConnection, but returns NULL and
 * sets *errorMessage to the libpq error when pgduck_server is not reachable.
 */
PGDuckConnection *
TryGetPGDuckConnection(char **errorMessage)
{
	InitializePGDuckClient();

	PGconn	   *connection = PQconnectdb(PgduckServerConninfo);

	if (PQstatus(connection) != CONNECTION_OK)
	{
		*errorMessage = pstrdup(PQerrorMessage(connection));

		PQfinish(connection);

		return NULL;
	}

	return TrackPGDuckConnection(connection, NULL, false);
}


/*
 * TryGetPGDuckConnectionWithConninfo is like TryGetPGDuckConnection, but
 * connects to the external query engine of the given foreign server at the
 * given conninfo, for the given user, who reaches it with the given user
 * mapping. With a valid serverId, releasing the connection keeps it in the
 * cache for TakeCachedQueryEngineConnection.
 *
 * The engine may be on another host, so unlike pgduck_server's socket the
 * connection attempt can block for long, and statement_timeout or a cancel
 * request interrupts it.
 */
PGDuckConnection *
TryGetPGDuckConnectionWithConninfo(const char *conninfo, const char *serverName,
								   Oid serverId, Oid userId, Oid userMappingId,
								   char **errorMessage)
{
	InitializePGDuckClient();

	PGconn	   *connection = ConnectToExternalQueryEngine(conninfo);

	if (connection == NULL)
	{
		*errorMessage = pstrdup("out of memory");
		return NULL;
	}

	if (PQstatus(connection) != CONNECTION_OK)
	{
		*errorMessage = pstrdup(PQerrorMessage(connection));

		DisconnectFromExternalQueryEngine(connection);

		return NULL;
	}

	PGDuckConnection *pgDuckConnection = TrackPGDuckConnection(connection, serverName, true);
	const char *reportedZoneName = PQparameterStatus(connection, "TimeZone");

	if (reportedZoneName != NULL)
		pgDuckConnection->timeZoneName =
			MemoryContextStrdup(PgDuckConnectionMemoryContext, reportedZoneName);

	if (OidIsValid(serverId))
	{
		QueryEngineConnectionCacheEntry *cacheEntry =
			GetQueryEngineConnectionCacheEntry(serverId, userId, userMappingId);
		PgDuckServerConnectionHashEntry *entry =
			hash_search(PgDuckConnectionHash, &pgDuckConnection->connectionId,
						HASH_FIND, NULL);

		entry->cacheKey = cacheEntry->key;
		entry->cacheGeneration = cacheEntry->generation;
		cacheEntry->connectionsInUse++;
	}

	return pgDuckConnection;
}


/*
 * TakeCachedQueryEngineConnection returns an idle connection to the external
 * query engine of the given foreign server that the given user kept, or NULL.
 *
 * A connection that the engine closed is dropped, as is one that did not use
 * a password if the user now has to use one, which happens when a superuser
 * stops being one.
 */
PGDuckConnection *
TakeCachedQueryEngineConnection(Oid serverId, Oid userId, Oid userMappingId,
								bool passwordRequired, const char *serverName)
{
	InitializePGDuckClient();

	QueryEngineConnectionCacheEntry *cacheEntry =
		GetQueryEngineConnectionCacheEntry(serverId, userId, userMappingId);

	while (cacheEntry->idleConnections != NIL)
	{
		IdleQueryEngineConnection *idleConnection = linitial(cacheEntry->idleConnections);
		PGconn	   *connection = idleConnection->conn;
		char	   *timeZoneName = idleConnection->timeZoneName;

		cacheEntry->idleConnections = list_delete_first(cacheEntry->idleConnections);
		pfree(idleConnection);

		if (PQstatus(connection) != CONNECTION_OK ||
			IdleConnectionHasInput(connection) ||
			(passwordRequired && !PQconnectionUsedPassword(connection)))
		{
			DisconnectFromExternalQueryEngine(connection);

			if (timeZoneName != NULL)
				pfree(timeZoneName);

			continue;
		}

		PGDuckConnection *pgDuckConnection = TrackPGDuckConnection(connection, serverName, true);
		PgDuckServerConnectionHashEntry *entry =
			hash_search(PgDuckConnectionHash, &pgDuckConnection->connectionId,
						HASH_FIND, NULL);

		pgDuckConnection->timeZoneName = timeZoneName;
		pgDuckConnection->kept = true;
		entry->cacheKey = cacheEntry->key;
		entry->cacheGeneration = cacheEntry->generation;
		cacheEntry->connectionsInUse++;

		return pgDuckConnection;
	}

	return NULL;
}


/*
 * IdleConnectionHasInput returns whether the engine sent something on an idle
 * connection, or closed it, such as when it terminated the backend that
 * served the connection.
 */
static bool
IdleConnectionHasInput(PGconn *connection)
{
	struct pollfd pollFd = {.fd = PQsocket(connection),.events = POLLIN};

	/* a poll that fails, such as when a signal interrupts it, tells nothing */
	return poll(&pollFd, 1, 0) > 0;
}


/*
 * GetQueryEngineConnectionCacheEntry returns the cache entry of the given
 * server and user. An entry that was invalidated, or whose user now reaches
 * the server with another user mapping, closes its idle connections and
 * starts a new generation.
 */
static QueryEngineConnectionCacheEntry *
GetQueryEngineConnectionCacheEntry(Oid serverId, Oid userId, Oid userMappingId)
{
	QueryEngineConnectionCacheKey key = {.serverId = serverId,.userId = userId};
	bool		found = false;
	QueryEngineConnectionCacheEntry *cacheEntry =
		hash_search(QueryEngineConnectionCache, &key, HASH_ENTER, &found);

	if (!found)
	{
		cacheEntry->idleConnections = NIL;
		cacheEntry->connectionsInUse = 0;
		cacheEntry->generation = 0;
	}
	else if (cacheEntry->invalidated || cacheEntry->userMappingId != userMappingId)
	{
		CloseIdleQueryEngineConnections(cacheEntry);
		cacheEntry->generation++;
	}
	else
		return cacheEntry;

	cacheEntry->userMappingId = userMappingId;
	cacheEntry->serverHashValue =
		GetSysCacheHashValue1(FOREIGNSERVEROID, ObjectIdGetDatum(serverId));
	cacheEntry->userMappingHashValue = OidIsValid(userMappingId) ?
		GetSysCacheHashValue1(USERMAPPINGOID, ObjectIdGetDatum(userMappingId)) : 0;
	cacheEntry->invalidated = false;

	return cacheEntry;
}


/*
 * CloseIdleQueryEngineConnections closes the idle connections of a cache
 * entry.
 */
static void
CloseIdleQueryEngineConnections(QueryEngineConnectionCacheEntry * cacheEntry)
{
	ListCell   *idleCell = NULL;

	foreach(idleCell, cacheEntry->idleConnections)
	{
		IdleQueryEngineConnection *idleConnection = lfirst(idleCell);

		DisconnectFromExternalQueryEngine(idleConnection->conn);

		if (idleConnection->timeZoneName != NULL)
			pfree(idleConnection->timeZoneName);

		pfree(idleConnection);
	}

	list_free(cacheEntry->idleConnections);
	cacheEntry->idleConnections = NIL;
}


/*
 * CloseInvalidatedQueryEngineConnections closes the idle connections of the
 * cache entries whose server or user mapping changed, and removes the entries
 * left without connections, such as those of a dropped server or role.
 */
static void
CloseInvalidatedQueryEngineConnections(void)
{
	if (QueryEngineConnectionCache == NULL)
		return;

	HASH_SEQ_STATUS status;
	QueryEngineConnectionCacheEntry *cacheEntry = NULL;

	hash_seq_init(&status, QueryEngineConnectionCache);
	while ((cacheEntry = hash_seq_search(&status)) != NULL)
	{
		if (cacheEntry->invalidated)
			CloseIdleQueryEngineConnections(cacheEntry);

		if (cacheEntry->idleConnections == NIL && cacheEntry->connectionsInUse == 0)
			hash_search(QueryEngineConnectionCache, &cacheEntry->key, HASH_REMOVE, NULL);
	}
}


/*
 * InvalidateQueryEngineConnections marks the cache entries of a foreign
 * server or user mapping that changed, or all of them for a hash value of 0.
 * Connections are only closed later, since this can run in the middle of a
 * query that uses them.
 */
static void
InvalidateQueryEngineConnections(Datum arg, int cacheId, uint32 hashValue)
{
	HASH_SEQ_STATUS status;
	QueryEngineConnectionCacheEntry *cacheEntry = NULL;

	hash_seq_init(&status, QueryEngineConnectionCache);
	while ((cacheEntry = hash_seq_search(&status)) != NULL)
	{
		if (hashValue == 0 ||
			(cacheId == FOREIGNSERVEROID && cacheEntry->serverHashValue == hashValue) ||
			(cacheId == USERMAPPINGOID && cacheEntry->userMappingHashValue == hashValue))
			cacheEntry->invalidated = true;
	}
}


/*
 * GetQueryEngineConnectionInfo returns a QueryEngineConnectionInfo for each
 * connection to an external query engine that this backend keeps, idle or in
 * use.
 */
List *
GetQueryEngineConnectionInfo(void)
{
	List	   *connections = NIL;

	if (QueryEngineConnectionCache == NULL)
		return NIL;

	HASH_SEQ_STATUS status;
	QueryEngineConnectionCacheEntry *cacheEntry = NULL;

	hash_seq_init(&status, QueryEngineConnectionCache);
	while ((cacheEntry = hash_seq_search(&status)) != NULL)
	{
		for (int idleIndex = 0; idleIndex < list_length(cacheEntry->idleConnections); idleIndex++)
			connections = lappend(connections,
								  MakeQueryEngineConnectionInfo(cacheEntry->key,
																!cacheEntry->invalidated,
																false));
	}

	/*
	 * A connection in use can be from an earlier generation of its cache
	 * entry, which is closed when it is released.
	 */
	PgDuckServerConnectionHashEntry *entry = NULL;

	hash_seq_init(&status, PgDuckConnectionHash);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		if (!OidIsValid(entry->cacheKey.serverId))
			continue;

		cacheEntry = hash_search(QueryEngineConnectionCache, &entry->cacheKey,
								 HASH_FIND, NULL);

		bool		valid = cacheEntry != NULL && !cacheEntry->invalidated &&
			cacheEntry->generation == entry->cacheGeneration;

		connections = lappend(connections,
							  MakeQueryEngineConnectionInfo(entry->cacheKey, valid, true));
	}

	return connections;
}


/*
 * MakeQueryEngineConnectionInfo returns a QueryEngineConnectionInfo of a
 * connection that the given cache key keeps.
 */
static QueryEngineConnectionInfo *
MakeQueryEngineConnectionInfo(QueryEngineConnectionCacheKey key, bool valid, bool inUse)
{
	QueryEngineConnectionInfo *info = palloc0(sizeof(QueryEngineConnectionInfo));

	info->serverId = key.serverId;
	info->userId = key.userId;
	info->valid = valid;
	info->inUse = inUse;
	return info;
}


/*
 * DisconnectQueryEngineConnections closes the idle connections that this
 * backend keeps to the external query engine of the given foreign server, or
 * of every server for InvalidOid, and returns whether it closed any. Those
 * in use are closed when they are released, with a warning now.
 */
bool
DisconnectQueryEngineConnections(Oid serverId)
{
	bool		closedAny = false;

	if (QueryEngineConnectionCache == NULL)
		return false;

	HASH_SEQ_STATUS status;
	QueryEngineConnectionCacheEntry *cacheEntry = NULL;

	hash_seq_init(&status, QueryEngineConnectionCache);
	while ((cacheEntry = hash_seq_search(&status)) != NULL)
	{
		if (OidIsValid(serverId) && cacheEntry->key.serverId != serverId)
			continue;

		closedAny |= cacheEntry->idleConnections != NIL;
		CloseIdleQueryEngineConnections(cacheEntry);

		if (cacheEntry->connectionsInUse > 0)
		{
			ForeignServer *server = GetForeignServerExtended(cacheEntry->key.serverId,
															 FSV_MISSING_OK);

			ereport(WARNING,
					(errmsg("cannot close a connection to server \"%s\" while it is in use",
							server != NULL ? server->servername : "?"),
					 errdetail("It is closed once the query that uses it ends.")));

			/* so that it is closed, not kept, when it is released */
			cacheEntry->invalidated = true;
		}
	}

	return closedAny;
}


/*
 * SetQueryEngineTimeZone sets the session's TimeZone on a connection to the
 * external query engine of the given foreign server, as
 * GetPGDuckConnectionWithSessionTimeZone does for pgduck_server. Whether an
 * engine accepted a zone is kept per engine, since one engine's answer does
 * not hold for another.
 */
void
SetQueryEngineTimeZone(PGDuckConnection * pgDuckConnection, Oid serverId)
{
	SetPGDuckTimeZone(pgDuckConnection, serverId);

	const char *engineZoneName = GetQueryEngineTimeZoneName(serverId);

	if (pgDuckConnection->timeZoneName != NULL)
		pfree(pgDuckConnection->timeZoneName);

	pgDuckConnection->timeZoneName = engineZoneName != NULL ?
		MemoryContextStrdup(PgDuckConnectionMemoryContext, engineZoneName) : NULL;
}


/*
 * GetQueryEngineTimeZoneName returns the TimeZone that SetQueryEngineTimeZone
 * set on the external query engine of the given foreign server for the
 * session's TimeZone, for a new connection to ask for, or NULL if it has not
 * set one yet. A PostgreSQL engine refuses a connection that asks for a zone
 * that it does not know, so a connection only asks for a zone that the engine
 * took.
 */
const char *
GetQueryEngineTimeZoneName(Oid serverId)
{
	PGDuckTimeZoneEntry *remembered =
		FindRememberedPGDuckTimeZone(serverId, pg_get_timezone_name(session_timezone));

	return remembered != NULL ? remembered->engineZoneName : NULL;
}


/*
 * TrackPGDuckConnection adds a new connection to the hash, so that it is
 * closed when the (sub)transaction that opened it ends.
 */
static PGDuckConnection *
TrackPGDuckConnection(PGconn *connection, const char *serverName,
					  bool releaseExternalFD)
{
	int			connectionId = ConnectionId++;
	bool		found = false;
	PgDuckServerConnectionHashEntry *entry =
		hash_search(PgDuckConnectionHash, &connectionId, HASH_ENTER, &found);

	if (!found)
	{
		entry->subTransactionId = GetCurrentSubTransactionId();
		entry->releaseExternalFD = releaseExternalFD;

		entry->pgDuckConnection.conn = connection;
		entry->pgDuckConnection.connectionId = connectionId;
		entry->pgDuckConnection.serverName =
			serverName != NULL ?
			MemoryContextStrdup(PgDuckConnectionMemoryContext, serverName) : NULL;
		entry->pgDuckConnection.timeZoneName = NULL;
		entry->pgDuckConnection.kept = false;
		entry->pgDuckConnection.engineTimedOut = false;
		entry->cacheKey.serverId = InvalidOid;
		entry->cacheKey.userId = InvalidOid;
		entry->cacheGeneration = 0;
	}

	return &entry->pgDuckConnection;
}


/*
 * SetPGDuckTimeZone makes the query engine evaluate time-zone-dependent
 * expressions in the session's TimeZone. Zones it cannot represent fall back
 * to UTC with a WARNING.
 *
 * pgduck_server's default TimeZone is read once per backend so connections in
 * a matching session TimeZone (such as UTC against Etc/UTC) skip the SET.
 * An external query engine, of the given server, does not skip the SET for
 * a matching default: it is reached as the remote user of a user mapping,
 * whose default zone can differ from another's.
 * Because pgduck_server ignores failed SET commands, and PostgreSQL rejects
 * an unknown zone as an invalid value, non-matching zones read the setting
 * back the first time this backend uses them on an engine and send only the
 * SET on later connections. Both caches assume an engine's TimeZone
 * configuration does not change during the backend's lifetime.
 */
static void
SetPGDuckTimeZone(PGDuckConnection * pgDuckConnection, Oid serverId)
{
	const char *sessionZoneName = pg_get_timezone_name(session_timezone);
	PGDuckTimeZoneEntry *remembered = FindRememberedPGDuckTimeZone(serverId,
																   sessionZoneName);

	if (remembered != NULL)
	{
		if (remembered->engineZoneName != NULL)
			TrySetPGDuckTimeZone(pgDuckConnection, remembered->engineZoneName, false);
		return;
	}

	bool		useDefault = !OidIsValid(serverId);

	if (useDefault)
		EnsurePGDuckDefaultTimeZone(pgDuckConnection);

	const char *engineZoneName = GetPGDuckTimeZoneName();

	if (engineZoneName != NULL)
	{
		if (useDefault && PGDuckTimeZoneMatchesDefault(engineZoneName))
		{
			RememberPGDuckTimeZone(serverId, sessionZoneName, NULL);
			return;
		}

		if (TrySetPGDuckTimeZone(pgDuckConnection, engineZoneName, true))
		{
			RememberPGDuckTimeZone(serverId, sessionZoneName, engineZoneName);
			return;
		}
	}

	bool		utcMatchesDefault = useDefault && PGDuckTimeZoneMatchesDefault("UTC");

	if (!utcMatchesDefault || engineZoneName != NULL)
	{
		if ((engineZoneName != NULL && strcmp(engineZoneName, "UTC") == 0) ||
			!TrySetPGDuckTimeZone(pgDuckConnection, "UTC", true))
		{
			ereport(ERROR,
					(errmsg("could not set query engine TimeZone to UTC")));
		}
	}

	ereport(WARNING,
			(errmsg("query engine does not support TimeZone \"%s\", using UTC",
					sessionZoneName),
			 errdetail("Time-zone-dependent results on lake tables may differ "
					   "from PostgreSQL.")));

	RememberPGDuckTimeZone(serverId, sessionZoneName,
						   utcMatchesDefault ? NULL : "UTC");
}


/*
 * EnsurePGDuckDefaultTimeZone reads pgduck_server's default TimeZone on a
 * fresh connection once per backend.
 */
static void
EnsurePGDuckDefaultTimeZone(PGDuckConnection * pgDuckConnection)
{
	if (IsPGDuckDefaultTimeZoneKnown)
		return;

	PGresult   *result = ExecuteQueryOnPGDuckConnection(pgDuckConnection,
														"SELECT current_setting('TimeZone')");

	CheckPGDuckResult(pgDuckConnection, result);

	if (PQresultStatus(result) == PGRES_TUPLES_OK &&
		PQntuples(result) == 1 &&
		PQnfields(result) == 1 &&
		!PQgetisnull(result, 0, 0))
	{
		PGDuckDefaultTimeZone = MemoryContextStrdup(TopMemoryContext,
													PQgetvalue(result, 0, 0));
	}

	PQclear(result);
	IsPGDuckDefaultTimeZoneKnown = true;
}


/*
 * PGDuckTimeZoneMatchesDefault returns whether timeZoneName has the same
 * meaning as pgduck_server's default TimeZone.
 *
 * PostgreSQL (IANA tzdata) and DuckDB (ICU) can disagree on historical
 * transitions of regional aliases, so only case-insensitive name matches and
 * fixed-offset zones with the same UTC offset (such as UTC and Etc/UTC) are
 * treated as equal.
 */
static bool
PGDuckTimeZoneMatchesDefault(const char *timeZoneName)
{
	if (PGDuckDefaultTimeZone == NULL)
		return false;

	if (pg_strcasecmp(timeZoneName, PGDuckDefaultTimeZone) == 0)
		return true;

	pg_tz	   *targetTz = pg_tzset(timeZoneName);
	pg_tz	   *defaultTz = pg_tzset(PGDuckDefaultTimeZone);
	long		targetOffset = 0;
	long		defaultOffset = 0;

	return targetTz != NULL &&
		defaultTz != NULL &&
		pg_get_timezone_offset(targetTz, &targetOffset) &&
		pg_get_timezone_offset(defaultTz, &defaultOffset) &&
		targetOffset == defaultOffset;
}


/*
 * TrySetPGDuckTimeZone sets the connection's TimeZone and returns whether the
 * query engine applied it, which is only checked with readBack=true.
 */
static bool
TrySetPGDuckTimeZone(PGDuckConnection * pgDuckConnection, const char *timeZoneName,
					 bool readBack)
{
	char	   *command = psprintf("SET TimeZone = %s%s",
								   quote_literal_cstr(timeZoneName),
								   readBack ? "; SELECT current_setting('TimeZone')" : "");
	PGresult   *result = ExecuteQueryOnPGDuckConnection(pgDuckConnection, command);

	/* PostgreSQL rejects a zone that it does not know as an invalid value */
	if (PQresultStatus(result) == PGRES_FATAL_ERROR)
	{
		const char *sqlState = PQresultErrorField(result, PG_DIAG_SQLSTATE);

		if (sqlState != NULL &&
			strcmp(sqlState, unpack_sql_state(ERRCODE_INVALID_PARAMETER_VALUE)) == 0)
		{
			PQclear(result);
			return false;
		}
	}

	CheckPGDuckResult(pgDuckConnection, result);

	bool		isSet = !readBack ||
		(PQresultStatus(result) == PGRES_TUPLES_OK &&
		 PQntuples(result) == 1 &&
		 PQnfields(result) == 1 &&
		 !PQgetisnull(result, 0, 0) &&
		 pg_strcasecmp(PQgetvalue(result, 0, 0), timeZoneName) == 0);

	PQclear(result);

	return isSet;
}


/*
 * GetPGDuckTimeZoneName returns the name of the session's TimeZone in the
 * query engine, or NULL if it has no equivalent there.
 *
 * Fixed offsets are spelled as Etc/GMT zones, because the query engine reads
 * POSIX names such as UTC+9 with the opposite sign. Etc/GMT zones only exist
 * for whole hours.
 */
static const char *
GetPGDuckTimeZoneName(void)
{
	long		utcOffset = 0;

	if (!pg_get_timezone_offset(session_timezone, &utcOffset))
		return pg_get_timezone_name(session_timezone);

	if (utcOffset == 0)
		return "UTC";

	if (utcOffset % SECS_PER_HOUR != 0 ||
		utcOffset < -12 * SECS_PER_HOUR || utcOffset > 14 * SECS_PER_HOUR)
		return NULL;

	/* Etc/GMT names use the POSIX sign, so Etc/GMT-9 is 9 hours east of UTC */
	return psprintf("Etc/GMT%+ld", -utcOffset / SECS_PER_HOUR);
}


/*
 * FindRememberedPGDuckTimeZone returns the cached entry for the given session
 * TimeZone on the query engine of the given server in this backend, or NULL
 * if it has not been used there yet.
 */
static PGDuckTimeZoneEntry *
FindRememberedPGDuckTimeZone(Oid serverId, const char *sessionZoneName)
{
	ListCell   *entryCell = NULL;

	foreach(entryCell, PGDuckTimeZoneEntries)
	{
		PGDuckTimeZoneEntry *entry = lfirst(entryCell);

		if (entry->serverId == serverId &&
			strcmp(entry->sessionZoneName, sessionZoneName) == 0)
			return entry;
	}

	return NULL;
}


/*
 * RememberPGDuckTimeZone records the zone to set on the query engine of the
 * given server for the given session TimeZone, or NULL when the engine's
 * default already matches it.
 */
static void
RememberPGDuckTimeZone(Oid serverId, const char *sessionZoneName,
					   const char *engineZoneName)
{
	MemoryContext oldContext = MemoryContextSwitchTo(TopMemoryContext);
	PGDuckTimeZoneEntry *entry = palloc0(sizeof(PGDuckTimeZoneEntry));

	entry->serverId = serverId;
	entry->sessionZoneName = pstrdup(sessionZoneName);
	entry->engineZoneName = engineZoneName != NULL ? pstrdup(engineZoneName) : NULL;

	PGDuckTimeZoneEntries = lappend(PGDuckTimeZoneEntries, entry);

	MemoryContextSwitchTo(oldContext);
}


/*
 * ReleasePGDuckConnection closes the current connection to the
 * pgduck_server, if any, or puts a connection to an external query engine
 * that is kept back into the cache. Releasing a connection that was already
 * released is a no-op.
 */
void
ReleasePGDuckConnection(PGDuckConnection * pgDuckConnection)
{
	ReleasePGDuckConnectionToCache(pgDuckConnection, true);
}


/*
 * ReleasePGDuckConnectionToCache closes a connection, or, with keepIfIdle,
 * puts a connection to an external query engine that is kept back into the
 * cache if it does not run a command, so that its state is known.
 */
static void
ReleasePGDuckConnectionToCache(PGDuckConnection * pgDuckConnection, bool keepIfIdle)
{
	/*
	 * GetPGDuckConnection never hands out an entry with a NULL conn, so a
	 * NULL here means this connection was already released.
	 */
	if (pgDuckConnection->conn == NULL)
		return;

	uint32		connectionId = pgDuckConnection->connectionId;
	bool		found = false;
	PgDuckServerConnectionHashEntry *entry =
		hash_search(PgDuckConnectionHash, &connectionId, HASH_FIND, &found);

	if (!found)
	{
		/*
		 * A released entry goes back to dynahash's freelist while the caller
		 * still points into it, so a handle we cannot find in the hash may
		 * already be closed or may belong to a newer connection that reused
		 * the entry. Leak it rather than risk closing the wrong connection.
		 */
		elog(WARNING, "ignoring release of untracked connection to query engine");
		return;
	}

	PGconn	   *conn = entry->pgDuckConnection.conn;
	char	   *serverName = entry->pgDuckConnection.serverName;
	char	   *timeZoneName = entry->pgDuckConnection.timeZoneName;
	bool		releaseExternalFD = entry->releaseExternalFD;
	QueryEngineConnectionCacheKey cacheKey = entry->cacheKey;
	uint32		cacheGeneration = entry->cacheGeneration;

	/*
	 * Clear the handle before removing the entry: HASH_REMOVE returns a
	 * dangling pointer, so this is the last point at which the entry, and
	 * with it the caller's PGDuckConnection, can be marked as released.
	 */
	entry->pgDuckConnection.conn = NULL;
	entry->pgDuckConnection.serverName = NULL;
	entry->pgDuckConnection.timeZoneName = NULL;

	hash_search(PgDuckConnectionHash, &connectionId, HASH_REMOVE, NULL);

	if (serverName != NULL)
		pfree(serverName);

	QueryEngineConnectionCacheEntry *cacheEntry = OidIsValid(cacheKey.serverId) ?
		hash_search(QueryEngineConnectionCache, &cacheKey, HASH_FIND, NULL) : NULL;

	if (cacheEntry != NULL)
	{
		cacheEntry->connectionsInUse--;

		/*
		 * Keep at most one idle connection per server and user: each holds a
		 * backend on the engine and an external file descriptor, out of the
		 * budget that postgres_fdw and dblink use too.
		 */
		if (keepIfIdle && !cacheEntry->invalidated &&
			cacheEntry->idleConnections == NIL &&
			cacheEntry->generation == cacheGeneration &&
			PQstatus(conn) == CONNECTION_OK &&
			PQtransactionStatus(conn) == PQTRANS_IDLE)
		{
			MemoryContext oldContext = MemoryContextSwitchTo(PgDuckConnectionMemoryContext);
			IdleQueryEngineConnection *idleConnection = palloc(sizeof(IdleQueryEngineConnection));

			idleConnection->conn = conn;
			idleConnection->timeZoneName = timeZoneName;
			cacheEntry->idleConnections = lappend(cacheEntry->idleConnections,
												  idleConnection);
			MemoryContextSwitchTo(oldContext);

			return;
		}
	}

	if (timeZoneName != NULL)
		pfree(timeZoneName);

	if (releaseExternalFD)
		DisconnectFromExternalQueryEngine(conn);
	else
		PQfinish(conn);
}


/*
 * SendQueryToPGDuck sends the given query over the connection.
 */
void
SendQueryToPGDuck(PGDuckConnection * pgDuckConnection, char *query)
{
	PGconn	   *conn = pgDuckConnection->conn;

	/* use text format */
	int			format = 0;

	/*
	 * Even though we don't have parameters, we use PQsendQueryParams because
	 * it uses extended query protocol, which activates streaming results on
	 * pgduck.
	 */
	int			sentQuery = PQsendQueryParams(conn, query,
											  0, NULL, NULL, NULL, NULL,
											  format);

	if (sentQuery == 0)
	{
		LogPGDuckErrorClass("lost_connection");
		ereport(ERROR, (errmsg("lost connection to query engine")));
	}
}


/*
 * ExecuteCommandInPGDuck executes the given command in pgduck and for writes
 * it returns the number of affected rows, or -1 otherwise.
 */
int64
ExecuteCommandInPGDuck(char *command)
{
	PGDuckConnection *pgDuckConn = GetPGDuckConnection();
	PGresult   *result = ExecuteQueryOnPGDuckConnection(pgDuckConn, command);

	/*
	 * If there's an error, make sure we release the connection.
	 *
	 * CheckPGDuckResult already clears the result in that case.
	 */
	PG_TRY();
	{
		CheckPGDuckResult(pgDuckConn, result);
	}
	PG_FINALLY();
	{
		ReleasePGDuckConnection(pgDuckConn);
	}
	PG_END_TRY();

	/*
	 * we do not expect rows to be returned, but affected rows could be
	 * interesting
	 */
	int64		rowsAffected = -1;

	char	   *commandTuples = PQcmdTuples(result);

	if (*commandTuples != '\0')
		rowsAffected = atol(commandTuples);

	PQclear(result);

	return rowsAffected;
}


/*
 * ExecuteCommandsInPGDuck executes the given commands in pgduck and for writes
 * it returns list of the number of affected rows, or -1 otherwise.
 */
List *
ExecuteCommandsInPGDuck(List *commands)
{
	List	   *rowsAffected = NIL;

	PGDuckConnection *pgDuckConn = GetPGDuckConnection();

	PG_TRY();
	{
		ListCell   *commandCell = NULL;

		foreach(commandCell, commands)
		{
			char	   *command = (char *) lfirst(commandCell);
			PGresult   *result = ExecuteQueryOnPGDuckConnection(pgDuckConn, command);

			CheckPGDuckResult(pgDuckConn, result);

			char	   *commandTuples = PQcmdTuples(result);
			int64		rowsAffectedValue = -1;

			if (*commandTuples != '\0')
				rowsAffectedValue = atol(commandTuples);

			PQclear(result);

			rowsAffected = lappend_int(rowsAffected, rowsAffectedValue);
		}
	}
	PG_FINALLY();
	{
		ReleasePGDuckConnection(pgDuckConn);
	}
	PG_END_TRY();

	return rowsAffected;
}


/*
 * ExecuteOptionalCommandInPGDuck runs the command in pgduck and returns true
 * if the command was successful, false otherwise.
 */
bool
ExecuteOptionalCommandInPGDuck(char *command)
{
	MemoryContext savedContext = CurrentMemoryContext;
	volatile bool success = false;

	PG_TRY();
	{
		ExecuteCommandInPGDuck(command);
		success = true;
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(savedContext);
		ErrorData  *edata = CopyErrorData();

		FlushErrorState();

		/* continue unless it was a cancellation */
		if (edata->sqlerrcode != ERRCODE_QUERY_CANCELED)
			edata->elevel = WARNING;

		ThrowErrorData(edata);

		success = false;
	}
	PG_END_TRY();

	return success;
}



/*
 * ExecuteQueryOnPGDuckConnection executes the given query in PGDuck on the
 * given connection.
 *
 * On a send failure we error instead of reconnecting and re-sending:
 * PQsendQuery can report failure after the query already reached the server,
 * so re-sending a write (e.g. a COPY ... TO that creates a data file) could
 * execute it twice. A connection to pgduck_server is a fresh one, so there is
 * nothing to rescue by resending; the transaction just aborts and retries. A
 * connection to an external query engine can be kept from an earlier query,
 * and then first gets an empty query or the SET of the session's TimeZone,
 * which runs again once on a new connection if the kept one broke while it
 * was idle (see GetQueryEngineConnection).
 */
PGresult *
ExecuteQueryOnPGDuckConnection(PGDuckConnection * pgDuckConnection,
							   const char *query)
{
	PGconn	   *conn = pgDuckConnection->conn;
#ifdef USE_ASSERT_CHECKING

	/*
	 * Never echo secret DDL: CREATE SECRET carries plaintext credentials, so
	 * even in assert-only debug builds we must not log them verbatim.
	 */
	if (strstr(query, "SECRET") != NULL)
		elog(DEBUG2, "PGDuck: <secret statement redacted>");
	else
		elog(DEBUG2, "PGDuck: %s", query);
#endif

	if (PQsendQuery(conn, query) == 0)
	{
		LogPGDuckErrorClass("lost_connection");
		ereport(ERROR, (errmsg("lost connection to query engine")));
	}

	return WaitForLastResult(pgDuckConnection);
}


/*
 * WaitForResult waits for a result from a prior asynchronous execution function call
 * while also checking for signals and postmaster death.
 */
PGresult *
WaitForResult(PGDuckConnection * pgDuckConnection)
{
	PGconn	   *conn = pgDuckConnection->conn;
	TimestampTz lastInputTime = 0;

	while (PQisBusy(conn))
	{
		int			wc;

		/* most results are already here, so only get the time when we wait */
		if (lastInputTime == 0)
			lastInputTime = GetCurrentTimestamp();

		/*
		 * Injection point used by tests to pause the worker here so the test
		 * can kill pgduck_server before PQconsumeInput is called, exercising
		 * the broken-connection cleanup path.
		 */
		INJECTION_POINT_COMPAT("pgduck-wait-for-result");

		long		waitTimeout = GetPGDuckWaitTimeout(lastInputTime);

		/* Sleep until there's something to do */
		wc = WaitLatchOrSocket(MyLatch,
							   WL_LATCH_SET | WL_SOCKET_READABLE |
							   WL_EXIT_ON_PM_DEATH |
							   (waitTimeout >= 0 ? WL_TIMEOUT : 0),
							   PQsocket(conn),
							   waitTimeout, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);

		CHECK_FOR_INTERRUPTS();

		if (wc & WL_TIMEOUT)
			ThrowPGDuckQueryTimeout(pgDuckConnection);

		/* Data available in socket? */
		if (wc & WL_SOCKET_READABLE)
		{
			if (!PQconsumeInput(conn))
			{
				/*
				 * Do not release the connection here: WaitForResult does not
				 * own it.  Connection lifetime is the caller's
				 * responsibility: either an enclosing PG_TRY/PG_FINALLY
				 * releases it, or the transaction/subtransaction abort
				 * callback (PGDuckClientTransactionCallback /
				 * ...SubtransactionCallback) sweeps it on XACT_EVENT_ABORT.
				 * Releasing here would risk a double-free or PQfinish() of a
				 * connection the caller still holds a pointer to.
				 */
				LogPGDuckErrorClass("lost_connection");
				ereport(ERROR, (errmsg("lost connection to query engine")));
			}

			lastInputTime = GetCurrentTimestamp();
		}
	}

	return PQgetResult(conn);
}


/*
 * GetPGDuckWaitTimeout returns how many milliseconds to wait for a query
 * engine that was last active at the given time before calling
 * ThrowPGDuckQueryTimeout, or -1 to wait without a timeout.
 *
 * Only background workers have a timeout, since they usually run without a
 * statement_timeout.
 */
long
GetPGDuckWaitTimeout(TimestampTz lastActivityTime)
{
	if (MyBgworkerEntry == NULL || BackgroundWorkerQueryTimeoutMs == 0)
		return -1;

	TimestampTz endtime = TimestampTzPlusMilliseconds(lastActivityTime,
													  BackgroundWorkerQueryTimeoutMs);

	return TimestampDifferenceMilliseconds(GetCurrentTimestamp(), endtime);
}


/*
 * ThrowPGDuckQueryTimeout cancels the query on a connection whose query engine
 * was silent for pg_lake_engine.background_worker_query_timeout, and throws an
 * error.
 *
 * The cancel request is sent here because some callers close the connection
 * on error without cancelling. The engine may not answer it either, so the
 * abort does not send more of them. Before PostgreSQL 17, PQcancel can then
 * block forever, so there the connection is only closed.
 */
void
ThrowPGDuckQueryTimeout(PGDuckConnection * pgDuckConnection)
{
	HASH_SEQ_STATUS status;
	PgDuckServerConnectionHashEntry *entry = NULL;

	hash_seq_init(&status, PgDuckConnectionHash);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		const char *serverName = entry->pgDuckConnection.serverName;
		bool		sameEngine = serverName == pgDuckConnection->serverName;

		if (serverName != NULL && pgDuckConnection->serverName != NULL)
			sameEngine = strcmp(serverName, pgDuckConnection->serverName) == 0;

		if (sameEngine)
			entry->pgDuckConnection.engineTimedOut = true;
	}

	LogPGDuckErrorClass("timeout");

#if PG_VERSION_NUM >= 170000
	StartCancelQuery(pgDuckConnection->conn,
					 TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
												 CONNECTION_CLEANUP_TIMEOUT));
#endif

	ereport(ERROR,
			(errcode(ERRCODE_QUERY_CANCELED),
			 errmsg("canceling query because the query engine sent nothing for %d ms",
					BackgroundWorkerQueryTimeoutMs),
			 errhint("If the query needs more time, increase "
					 "pg_lake_engine.background_worker_query_timeout.")));
}


/*
 * WaitForLastResult waits for the result from a prior asynchronous execution function call.
 *
 * This function offers quick responsiveness by checking for any interruptions.
 *
 * This function emulates PQexec()'s behavior of returning the last result
 * when there are many.
 *
 * Caller is responsible for the error handling on the result.
 *
 * Derived from pgfdw_get_result
 */
PGresult *
WaitForLastResult(PGDuckConnection * pgDuckConnection)
{
	PGresult   *volatile last_res = NULL;

	/* In what follows, do not leak any PGresults on an error. */
	PG_TRY();
	{
		for (;;)
		{
			PGresult   *res = WaitForResult(pgDuckConnection);

			if (res == NULL)
				break;			/* query is complete */

			PQclear(last_res);
			last_res = res;
		}
	}
	PG_CATCH();
	{
		PQclear(last_res);
		PG_RE_THROW();
	}
	PG_END_TRY();

	return last_res;
}


/*
 * CheckPGDuckResult throws the error received over a connection, if any.
 *
 * PQclear is called on the result in case of error.
 */
void
CheckPGDuckResult(PGDuckConnection * pgDuckConnection, PGresult *result)
{
	PG_TRY();
	{
		ThrowIfPGDuckResultHasError(pgDuckConnection, result);
	}
	PG_CATCH();
	{
		PQclear(result);
		PG_RE_THROW();
	}
	PG_END_TRY();

}


/*
 * PGDUCK_ENGINE_ERROR_PREFIX marks LOG lines that carry only a canned class
 * (never DuckDB/query text).
 */
#define PGDUCK_ENGINE_ERROR_PREFIX "pgduck_engine_error: "

/*
 * ClassifyPGDuckErrorSqlState maps the SQLSTATE reported by pgduck_server to a
 * PII-free class. Codes we do not distinguish are "other".
 */
static const char *
ClassifyPGDuckErrorSqlState(int sqlState)
{
	switch (sqlState)
	{
		case ERRCODE_OUT_OF_MEMORY:
			return "out_of_memory";
		case ERRCODE_IO_ERROR:
			return "io_error";
		case ERRCODE_INVALID_PARAMETER_VALUE:
			return "invalid_input";
		case ERRCODE_INTERNAL_ERROR:
			return "internal_error";
		default:
			return "other";
	}
}


/*
 * LogPGDuckErrorClass emits a LOG line with only the canned class.
 */
static void
LogPGDuckErrorClass(const char *errorClass)
{
	if (!LogPGDuckEngineErrors)
		return;

	elog(LOG, PGDUCK_ENGINE_ERROR_PREFIX "%s", errorClass);
}


/*
 * PGDuckResultHasError returns true when the result carries an error status.
 * Use this when you need a non-throwing check (e.g. deciding whether to retry
 * before calling ThrowIfPGDuckResultHasError on the final attempt).
 */
bool
PGDuckResultHasError(PGresult *result)
{
	ExecStatusType resultStatus = PQresultStatus(result);

	return !(resultStatus == PGRES_TUPLES_OK ||
			 resultStatus == PGRES_COMMAND_OK ||
			 resultStatus == PGRES_SINGLE_TUPLE);
}


/*
 * ThrowIfPGDuckResultHasError throws the error received over a connection, if any.
 */
void
ThrowIfPGDuckResultHasError(PGDuckConnection * pgDuckConnection, PGresult *result)
{
	if (!PGDuckResultHasError(result))
		return;

	char	   *message = PQresultErrorField(result, PG_DIAG_MESSAGE_PRIMARY);
	char	   *messageDetail = PQresultErrorField(result, PG_DIAG_MESSAGE_DETAIL);
	char	   *messageHint = PQresultErrorField(result, PG_DIAG_MESSAGE_HINT);
	char	   *messageContext = PQresultErrorField(result, PG_DIAG_CONTEXT);
	char	   *sqlStateString = PQresultErrorField(result, PG_DIAG_SQLSTATE);
	int			sqlState = ERRCODE_INTERNAL_ERROR;

	if (sqlStateString != NULL)
	{
		sqlState = MAKE_SQLSTATE(sqlStateString[0],
								 sqlStateString[1],
								 sqlStateString[2],
								 sqlStateString[3],
								 sqlStateString[4]);
	}

	if (message == NULL)
	{
		message = pchomp(PQerrorMessage(pgDuckConnection->conn));
	}

	LogPGDuckErrorClass(ClassifyPGDuckErrorSqlState(sqlState));

	ereport(ERROR, (errcode(sqlState),
					errmsg("%s", message),
					messageDetail ? errdetail("%s", messageDetail) : 0,
					messageHint ? errhint("%s", messageHint) : 0,
					messageContext ? errcontext("%s", messageContext) : 0,
					pgDuckConnection->serverName != NULL ?
					errcontext("remote query on server \"%s\"",
							   pgDuckConnection->serverName) : 0));
}


/*
 * PGDuckClientTransactionCallback is called at the end of a
 * transaction.
 */
static void
PGDuckClientTransactionCallback(XactEvent event, void *arg)
{
	/*
	 * Release all connections at the end of a transaction.
	 *
	 * For abort cases, we release the connections on behalf of the caller as
	 * the caller might not have the chance to release the connection. For
	 * commit cases, we normally expect all the connections to be released by
	 * the caller. However, we release the connections just in case the caller
	 * forgets to release them.
	 *
	 * This is the transaction callback, so we release all the connections.
	 */
	if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT ||
		event == XACT_EVENT_PRE_COMMIT || event == XACT_EVENT_PARALLEL_PRE_COMMIT)
	{
		int			releasedConnections = ReleaseAllPGDuckConnections(InvalidSubTransactionId);

		/* we expect all callers to release connections on successful commits */
		if ((event == XACT_EVENT_PRE_COMMIT || event == XACT_EVENT_PARALLEL_PRE_COMMIT) &&
			releasedConnections > 0)
		{
			elog(WARNING, "released %d connections on transaction commit",
				 releasedConnections);
		}

		CloseInvalidatedQueryEngineConnections();
	}
}


/*
 *  Releases all PgDuck server connections.
 *
 * This function iterates over the PgDuck server connection hash table and
 * cancels any running command on each connection. It then releases the
 * PgDuck connection.
 *
 * If subTransactionId is not InvalidSubTransactionId, it releases only the
 * connections that are established within the given sub-transaction.
 */
static uint32
ReleaseAllPGDuckConnections(SubTransactionId subTransactionId)
{
	int			releasedConnections = 0;
	HASH_SEQ_STATUS status;
	PgDuckServerConnectionHashEntry *entry;

	hash_seq_init(&status, PgDuckConnectionHash);
	while ((entry = (PgDuckServerConnectionHashEntry *) hash_seq_search(&status)) != 0)
	{
		if (subTransactionId == InvalidSubTransactionId ||
			entry->subTransactionId == subTransactionId)
		{
			/*
			 * Cancel any running command on the connection, unless the engine
			 * may not answer the cancel request.
			 */
			if (!entry->pgDuckConnection.engineTimedOut)
				CancelRunningCommandOnConnection(entry->pgDuckConnection.conn);

			/* a connection the caller did not release is in an unknown state */
			ReleasePGDuckConnectionToCache(&entry->pgDuckConnection, false);

			++releasedConnections;
		}
	}

	return releasedConnections;
}


/*
 * PGDuckClientSubtransactionCallback is called at the end of a
 * subtransaction.
 */
static void
PGDuckClientSubtransactionCallback(SubXactEvent event, SubTransactionId mySubid,
								   SubTransactionId parentSubid, void *arg)
{
	/*
	 * Release all connections that are established within this subtransaction
	 * at the end of a sub-transaction.
	 *
	 * For abort cases, we release the connections on behalf of the caller as
	 * the caller might not have the chance to release the connection. For
	 * commit cases, we normally expect all the connections to be released by
	 * the caller. However, we release the connections just in case the caller
	 * forgets to release them.
	 *
	 * This is the sub-transaction callback, so we release only the
	 * connections that are established within this sub-transaction.
	 */
	if (event == SUBXACT_EVENT_ABORT_SUB ||
		event == SUBXACT_EVENT_COMMIT_SUB)
	{
		int			releasedConnections = ReleaseAllPGDuckConnections(mySubid);

		/* we expect all callers to release connections on successful commits */
		if (event == SUBXACT_EVENT_COMMIT_SUB && releasedConnections > 0)
			elog(WARNING, "released %d connections on subtransaction commit",
				 releasedConnections);
	}
}


/*
 * CancelRunningCommandOnConnection cancels a pending query and then closes the connection.
 */
static void
CancelRunningCommandOnConnection(PGconn *conn)
{
	if (conn == NULL)
	{
		/* no active connection */
		return;
	}

	if (PQstatus(conn) != CONNECTION_OK)
	{
		/* connection is broken, nothing to do */
		return;
	}

	if (PQtransactionStatus(conn) == PQTRANS_ACTIVE)
	{
		/* a query is still running, cancel it */
		if (!CancelQuery(conn))
		{
			return;
		}
	}

	/* we currently don't have "idle in transaction" status */
	Assert(PQtransactionStatus(conn) == PQTRANS_IDLE);
}


/*
 * Cancel the currently-in-progress query (whose query text we do not have)
 * and ignore the result.  Returns true if we successfully cancel the query
 * and discard any pending result, and false if not.
 *
 * It's not a huge problem if we throw an ERROR here, but if we get into error
 * recursion trouble, we'll end up slamming the connection shut, which will
 * necessitate failing the entire toplevel transaction even if subtransactions
 * were used.  Try to use WARNING where we can.
 */
static bool
CancelQuery(PGconn *conn)
{
	TimestampTz endtime;

	/*
	 * If it takes too long to cancel the query and discard the result, assume
	 * the connection is dead.
	 */
	endtime = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
										  CONNECTION_CLEANUP_TIMEOUT);

	if (!StartCancelQuery(conn, endtime))
		return false;
	return FinishCancelQuery(conn, endtime, false);
}


/*
 * StartCancelQuery sends a cancellation over the given connection. From
 * PostgreSQL 17 on, it waits for the server at most until endtime, so that an
 * external query engine that never answers cannot hang the backend.
 *
 * Copied from pgfdw_cancel_query_begin.
 */
static bool
StartCancelQuery(PGconn *conn, TimestampTz endtime)
{
#if PG_VERSION_NUM >= 170000
	const char *errorMessage = CancelQueryEngineCommand(conn, endtime);

	if (errorMessage != NULL)
	{
		ereport(WARNING,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("could not send cancel request: %s", errorMessage)));
		return false;
	}

	return true;
#else
	PGcancel   *cancel;
	char		errbuf[256];

	/*
	 * Issue cancel request.  Unfortunately, there's no good way to limit the
	 * amount of time that we might block inside PQgetCancel().
	 */
	if ((cancel = PQgetCancel(conn)))
	{
		if (!PQcancel(cancel, errbuf, sizeof(errbuf)))
		{
			ereport(WARNING,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("could not send cancel request: %s",
							errbuf)));
			PQfreeCancel(cancel);
			return false;
		}
		PQfreeCancel(cancel);
	}

	return true;
#endif
}

/*
 * FinishCancelQuery finishes a cancellation started by StartCancelQuery.
 *
 * Copied ad verbatim from pgfdw_cancel_query_end
 */
static bool
FinishCancelQuery(PGconn *conn, TimestampTz endtime, bool consume_input)
{
	PGresult   *result = NULL;
	bool		timed_out;

	/*
	 * If requested, consume whatever data is available from the socket. (Note
	 * that if all data is available, this allows WaitForLastResultWithTimeout
	 * to call PQgetResult without forcing the overhead of WaitLatchOrSocket,
	 * which would be large compared to the overhead of PQconsumeInput.)
	 */
	if (consume_input && !PQconsumeInput(conn))
	{
		ereport(WARNING,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("could not get result of cancel request: %s",
						pchomp(PQerrorMessage(conn)))));
		return false;
	}

	/* Get and discard the result of the query. */
	if (WaitForLastResultWithTimeout(conn, endtime, &result, &timed_out))
	{
		if (timed_out)
			ereport(WARNING,
					(errmsg("could not get result of cancel request due to timeout")));
		else
			ereport(WARNING,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("could not get result of cancel request: %s",
							pchomp(PQerrorMessage(conn)))));

		return false;
	}
	PQclear(result);

	return true;
}


/*
 * WaitForLastResultWithTimeout gets the result of a query that is in progress.  This
 * might be a query that is being interrupted by transaction abort, or it might
 * be a query that was initiated as part of transaction abort to get the remote
 * side back to the appropriate state.
 *
 * endtime is the time at which we should give up and assume the remote
 * side is dead.  Returns true if the timeout expired or connection trouble
 * occurred, false otherwise.  Sets *result except in case of a timeout.
 * Sets timed_out to true only when the timeout expired.
 *
 * Copied ad verbatim from pgfdw_get_cleanup_result
 */
static bool
WaitForLastResultWithTimeout(PGconn *conn, TimestampTz endtime,
							 PGresult **result, bool *timed_out)
{
	volatile bool failed = false;
	PGresult   *volatile last_res = NULL;

	*timed_out = false;

	/* In what follows, do not leak any PGresults on an error. */
	PG_TRY();
	{
		for (;;)
		{
			PGresult   *res;

			while (PQisBusy(conn))
			{
				int			wc;
				TimestampTz now = GetCurrentTimestamp();
				long		cur_timeout;

				/* If timeout has expired, give up, else get sleep time. */
				cur_timeout = TimestampDifferenceMilliseconds(now, endtime);
				if (cur_timeout <= 0)
				{
					*timed_out = true;
					failed = true;
					goto exit;
				}

				/* Sleep until there's something to do */
				wc = WaitLatchOrSocket(MyLatch,
									   WL_LATCH_SET | WL_SOCKET_READABLE |
									   WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
									   PQsocket(conn),
									   cur_timeout, PG_WAIT_EXTENSION);
				ResetLatch(MyLatch);

				CHECK_FOR_INTERRUPTS();

				/* Data available in socket? */
				if (wc & WL_SOCKET_READABLE)
				{
					if (!PQconsumeInput(conn))
					{
						/* connection trouble */
						failed = true;
						goto exit;
					}
				}
			}

			res = PQgetResult(conn);
			if (res == NULL)
				break;			/* query is complete */

			bool		isCopyOut = PQresultStatus(res) == PGRES_COPY_OUT;

			PQclear(last_res);
			last_res = res;

			if (isCopyOut)
			{
				/*
				 * We prefer not to wait for CopyOut responses, because the
				 * logic is complex and closing the connection might be more
				 * effective at stopping the command.
				 *
				 * This is not a real failure condition, but we treat it as
				 * such since we failed to complete cancellation.
				 */
				failed = true;
				break;
			}
		}
exit:	;
	}
	PG_CATCH();
	{
		PQclear(last_res);
		PG_RE_THROW();
	}
	PG_END_TRY();

	if (failed)
		PQclear(last_res);
	else
		*result = last_res;
	return failed;
}


/*
 * GetSingleValueFromPGDuck runs a query with a single value
 * as a result and returns the value as text.
 */
char *
GetSingleValueFromPGDuck(char *query)
{
	char	   *value = NULL;

	PGDuckConnection *pgDuckConn = GetPGDuckConnection();
	PGresult   *result = ExecuteQueryOnPGDuckConnection(pgDuckConn, query);

	CheckPGDuckResult(pgDuckConn, result);

	/* make sure we PQclear the result */
	PG_TRY();
	{
		int			rowCount = PQntuples(result);
		int			columnCount = PQnfields(result);

		if (columnCount < 1)
			ereport(ERROR, (errmsg("unexpected column count %d", columnCount)));

		if (rowCount < 1)
			ereport(ERROR, (errmsg("unexpected row count %d", rowCount)));

		value = pstrdup(PQgetvalue(result, 0, 0));

		PQclear(result);
	}
	PG_CATCH();
	{
		PQclear(result);
		PG_RE_THROW();
	}
	PG_END_TRY();

	ReleasePGDuckConnection(pgDuckConn);

	return value;
}



/*
* SendQueryWithParams sends a query with parameters to the pgduck server.
* It is a wrapper around PQsendQueryParams() followed by PQsetSingleRowMode().
*/
void
SendQueryWithParams(PGDuckConnection * pgduckConn, char *queryString,
					int numParams, const char **parameterValues)
{
	PGconn	   *conn = pgduckConn->conn;

	/*
	 * Notice that we pass NULL for paramTypes, thus forcing the remote server
	 * to infer types for all parameters.  Since we explicitly cast every
	 * parameter (see rewrite_query.c), the "inference" is trivial and will
	 * produce the desired result.  This allows us to avoid assuming that the
	 * remote server has the same OIDs we do for the parameters' types.
	 */
	if (!PQsendQueryParams(conn, queryString, numParams,
						   NULL, parameterValues, NULL, NULL, 0))
	{
		LogPGDuckErrorClass("lost_connection");
		ereport(ERROR, (errcode(ERRCODE_IO_ERROR),
						errmsg("lost connection to query engine")));
	}

	/* postgres lets to set single row mode after sending the query */
	int			singleRowMode = PQsetSingleRowMode(conn);

	if (singleRowMode == 0)
	{
		elog(ERROR, "could not set single row mode for connection");
	}
}

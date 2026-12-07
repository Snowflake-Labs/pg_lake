/*
 * Copyright 2026 Snowflake Inc.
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
#include "libpq-fe.h"

#include "access/htup_details.h"
#include "access/reloptions.h"
#include "catalog/pg_class.h"
#include "catalog/pg_foreign_table.h"
#include "catalog/pg_user_mapping.h"
#include "commands/defrem.h"
#include "foreign/foreign.h"
#include "lib/stringinfo.h"
#include "nodes/nodeFuncs.h"
#include "nodes/parsenodes.h"
#include "parser/parse_relation.h"
#include "pg_lake/parsetree/options.h"
#include "pg_lake/pgduck/client.h"
#include "pg_lake/pgduck/query_engine.h"
#include "pg_lake/util/rel_utils.h"
#include "utils/syscache.h"


/*
 * FindQueryEngineContext keeps context during the FindQueryEngineWalker.
 */
typedef struct FindQueryEngineContext
{
	/* permission infos of the query currently being walked */
	List	   *rteperminfos;

	/* query engine of the first table found, which all tables must share */
	QueryEngine queryEngine;
	bool		hasQueryEngine;
}			FindQueryEngineContext;


static bool FindQueryEngineWalker(Node *node, FindQueryEngineContext * context);
static void CheckSameQueryEngine(QueryEngine queryEngine, QueryEngine otherEngine);
static PGDuckConnection * GetExternalEngineConnection(Oid serverId, Oid userId,
													  const char *timeZoneName);
static bool ConnectionHasTimeZone(PGDuckConnection * connection,
								  const char *timeZoneName);
static bool KeptConnectionBroke(PGDuckConnection * connection);
static PGDuckConnection * ReplaceKeptConnection(PGDuckConnection * connection,
												QueryEngine queryEngine,
												bool setSessionTimeZone);
static List *GetExternalEngineUserOptions(Oid userId, Oid serverId,
										  Oid *userMappingId);
static char *BuildExternalEngineConninfo(ForeignServer *server, List *userOptions,
										 const char *timeZoneName);
static void AppendConninfoOption(StringInfo conninfo, const char *keyword,
								 const char *value);


/*
 * IsExternalEngineTable returns whether the given relation is a foreign table
 * of the pg_lake_remote foreign data wrapper, which is served by an external
 * query engine. Users name these servers, so unlike lake tables we identify
 * them by their foreign data wrapper.
 */
bool
IsExternalEngineTable(Oid relationId)
{
	HeapTuple	foreignTableTuple = SearchSysCache1(FOREIGNTABLEREL,
													ObjectIdGetDatum(relationId));

	if (!HeapTupleIsValid(foreignTableTuple))
		return false;

	Oid			serverId = ((Form_pg_foreign_table) GETSTRUCT(foreignTableTuple))->ftserver;

	ReleaseSysCache(foreignTableTuple);

	ForeignServer *server = GetForeignServer(serverId);
	Oid			remoteFdwId = get_foreign_data_wrapper_oid(PG_LAKE_REMOTE_FDW_NAME, true);

	return OidIsValid(remoteFdwId) && server->fdwid == remoteFdwId;
}


/*
 * IsQueryEngineTable returns whether the RTE is a table that is served by a
 * query engine: a pg_lake table or a table of an external query engine.
 */
bool
IsQueryEngineTable(RangeTblEntry *rte)
{
	if (rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_FOREIGN_TABLE)
		return false;

	return IsAnyLakeForeignTableById(rte->relid) || IsExternalEngineTable(rte->relid);
}


/*
 * QueryEnginesEqual returns whether a query can be sent to both engines as
 * one: the same server, read as the same user.
 */
bool
QueryEnginesEqual(QueryEngine left, QueryEngine right)
{
	return left.serverId == right.serverId && left.userId == right.userId;
}


/*
 * GetRelationQueryEngine returns the query engine that serves the given
 * relation when it is read as checkAsUser.
 */
QueryEngine
GetRelationQueryEngine(Oid relationId, Oid checkAsUser)
{
	if (IsExternalEngineTable(relationId))
	{
		QueryEngine queryEngine = {
			.serverId = GetForeignTable(relationId)->serverid,
			.userId = checkAsUser
		};

		return queryEngine;
	}

	if (!IsAnyLakeForeignTableById(relationId))
		elog(ERROR, "relation %s is not served by a query engine",
			 GetQualifiedRelationName(relationId));

	return PGDUCK_QUERY_ENGINE;
}


/*
 * GetRteQueryEngine returns the query engine that serves the relation of an
 * RTE of a query with the given permission infos.
 */
QueryEngine
GetRteQueryEngine(RangeTblEntry *rte, List *rteperminfos)
{
	Oid			checkAsUser = InvalidOid;

	if (rte->perminfoindex != 0)
		checkAsUser = getRTEPermissionInfo(rteperminfos, rte)->checkAsUser;

	return GetRelationQueryEngine(rte->relid, checkAsUser);
}


/*
 * GetQueryEngineForRteList returns the query engine that serves the relations
 * in the given list of RTEs, which are all read as checkAsUser. A single
 * query can only be sent to one engine, so all relations must be served by
 * the same engine. A query that reads no relations runs on pgduck_server.
 */
QueryEngine
GetQueryEngineForRteList(List *rteList, Oid checkAsUser)
{
	QueryEngine queryEngine = PGDUCK_QUERY_ENGINE;
	ListCell   *rteCell = NULL;

	foreach(rteCell, rteList)
	{
		RangeTblEntry *rte = (RangeTblEntry *) lfirst(rteCell);
		QueryEngine relationEngine = GetRelationQueryEngine(rte->relid, checkAsUser);

		if (foreach_current_index(rteCell) > 0)
			CheckSameQueryEngine(queryEngine, relationEngine);

		queryEngine = relationEngine;
	}

	return queryEngine;
}


/*
 * GetQueryEngineForQuery returns the query engine that serves the tables of
 * the given query, including those of its subqueries, each read as the user
 * of its own permission info. A query that reads no tables runs on
 * pgduck_server.
 */
QueryEngine
GetQueryEngineForQuery(Query *query)
{
	FindQueryEngineContext context = {
		.rteperminfos = NIL,
		.queryEngine = PGDUCK_QUERY_ENGINE,
		.hasQueryEngine = false
	};

	FindQueryEngineWalker((Node *) query, &context);

	return context.queryEngine;
}


/*
 * FindQueryEngineWalker sets context->queryEngine to the engine of the tables
 * that a query engine serves, and checks that they all share it.
 */
static bool
FindQueryEngineWalker(Node *node, FindQueryEngineContext * context)
{
	if (node == NULL)
		return false;

	if (IsA(node, Query))
	{
		Query	   *query = (Query *) node;
		List	   *prevRtePermInfos = context->rteperminfos;

		context->rteperminfos = query->rteperminfos;

		bool		found = query_tree_walker(query, FindQueryEngineWalker,
											  context, QTW_EXAMINE_RTES_BEFORE);

		context->rteperminfos = prevRtePermInfos;

		return found;
	}

	if (IsA(node, RangeTblEntry))
	{
		RangeTblEntry *rte = (RangeTblEntry *) node;

		if (!IsQueryEngineTable(rte))
			return false;

		QueryEngine relationEngine = GetRteQueryEngine(rte, context->rteperminfos);

		if (context->hasQueryEngine)
			CheckSameQueryEngine(context->queryEngine, relationEngine);

		context->queryEngine = relationEngine;
		context->hasQueryEngine = true;

		return false;
	}

	return expression_tree_walker(node, FindQueryEngineWalker, context);
}


/*
 * CheckSameQueryEngine errors out if the tables of a query are served by
 * different engines, which the planner does not send a query to as a whole.
 */
static void
CheckSameQueryEngine(QueryEngine queryEngine, QueryEngine otherEngine)
{
	if (!QueryEnginesEqual(queryEngine, otherEngine))
		elog(ERROR, "cannot query relations served by different query "
			 "engines together");
}


/*
 * GetQueryEngineName returns the name of the given query engine: the name of
 * its foreign server, or pgduck_server.
 */
char *
GetQueryEngineName(QueryEngine queryEngine)
{
	if (QueryEnginesEqual(queryEngine, PGDUCK_QUERY_ENGINE))
		return "pgduck_server";

	return GetForeignServer(queryEngine.serverId)->servername;
}


/*
 * GetQueryEngineConnection returns a new connection to the given query
 * engine. With setSessionTimeZone, the connection evaluates expressions in the
 * session's TimeZone, which a connection that runs a user's query needs. An
 * external engine is reached with the user mapping of the user that the
 * tables are read as, or of the current user if it is InvalidOid, like
 * ExecCheckPermissions does.
 *
 * An external engine gets a TimeZone that it took before when we connect,
 * and a SET if the connection is not known to run in that zone: the first
 * time this backend uses the zone on the engine, on engines that ignore the
 * options of a connection, and on a cached connection last used in another
 * zone.
 */
PGDuckConnection *
GetQueryEngineConnection(QueryEngine queryEngine, bool setSessionTimeZone)
{
	if (QueryEnginesEqual(queryEngine, PGDUCK_QUERY_ENGINE))
	{
		if (setSessionTimeZone)
			return GetPGDuckConnectionWithSessionTimeZone();

		return GetPGDuckConnection();
	}

	Oid			userId = OidIsValid(queryEngine.userId) ? queryEngine.userId : GetUserId();
	const char *timeZoneName = setSessionTimeZone ?
		GetQueryEngineTimeZoneName(queryEngine.serverId) : NULL;
	PGDuckConnection *connection = GetExternalEngineConnection(queryEngine.serverId,
															   userId, timeZoneName);

	if (setSessionTimeZone && !ConnectionHasTimeZone(connection, timeZoneName))
	{
		MemoryContext context = CurrentMemoryContext;
		volatile bool broke = false;

		PG_TRY();
		{
			SetQueryEngineTimeZone(connection, queryEngine.serverId);

			/* it answered, so it didn't break while it was kept */
			connection->kept = false;
		}
		PG_CATCH();
		{
			MemoryContextSwitchTo(context);

			/* a cancel stays one, whatever happened to the connection */
			if (geterrcode() == ERRCODE_QUERY_CANCELED ||
				!KeptConnectionBroke(connection))
			{
				ReleasePGDuckConnection(connection);
				PG_RE_THROW();
			}

			FlushErrorState();
			broke = true;
		}
		PG_END_TRY();

		/* a new connection asks for the session's zone when it starts */
		if (broke)
			connection = ReplaceKeptConnection(connection, queryEngine, true);
	}

	return connection;
}


/*
 * KeptConnectionBroke returns whether a command failed because the connection
 * it was sent on was kept from an earlier query, and broke while it was idle,
 * such as when a NAT or a load balancer dropped it. The check before a kept
 * connection is reused only notices one that the engine closed.
 */
static bool
KeptConnectionBroke(PGDuckConnection * connection)
{
	return connection->kept && PQstatus(connection->conn) == CONNECTION_BAD;
}


/*
 * ReplaceKeptConnection closes a connection that KeptConnectionBroke found
 * broken, and returns another connection to the same engine, on which the
 * failed command can run again. As postgres_fdw does on the first use of a
 * kept connection in a transaction, the command runs again once: a failure
 * on the connection returned is not retried.
 */
static PGDuckConnection *
ReplaceKeptConnection(PGDuckConnection * connection, QueryEngine queryEngine,
					  bool setSessionTimeZone)
{
	/* a broken connection is closed, not kept */
	ReleasePGDuckConnection(connection);

	PGDuckConnection *newConnection = GetQueryEngineConnection(queryEngine,
															   setSessionTimeZone);

	newConnection->kept = false;
	return newConnection;
}


/*
 * WaitForFirstScanResult waits for the first result of the query of a scan,
 * which only reads, and if the connection was kept and turned out broken
 * before any row came back, sends the query again on a new connection and
 * waits for that one.
 */
PGresult *
WaitForFirstScanResult(PGDuckConnection * *connection, QueryEngine queryEngine,
					   bool setSessionTimeZone, char *query, int numParams,
					   const char **parameterValues)
{
	MemoryContext context = CurrentMemoryContext;
	PGresult   *volatile result = NULL;
	volatile bool broke = false;

	PG_TRY();
	{
		result = WaitForResult(*connection);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(context);

		/* a cancel stays one, whatever happened to the connection */
		if (geterrcode() == ERRCODE_QUERY_CANCELED ||
			!KeptConnectionBroke(*connection))
			PG_RE_THROW();

		FlushErrorState();
		broke = true;
	}
	PG_END_TRY();

	if (!broke && result != NULL && PQresultStatus(result) == PGRES_FATAL_ERROR &&
		KeptConnectionBroke(*connection))
	{
		PQclear(result);
		result = NULL;
		broke = true;
	}

	if (!broke)
	{
		/* it answered, so a later failure isn't one of a kept connection */
		(*connection)->kept = false;
		return result;
	}

	*connection = ReplaceKeptConnection(*connection, queryEngine, setSessionTimeZone);
	SendQueryWithParams(*connection, query, numParams, parameterValues);
	return WaitForResult(*connection);
}


/*
 * GetExternalEngineConnection returns a connection to the external query
 * engine of the given foreign server, as the given user: one that the user
 * kept, unless the server's keep_connections option is false, or else a new
 * one that asks the engine for the given TimeZone unless it is NULL.
 *
 * Like postgres_fdw, non-superusers have to authenticate with the password
 * from their user mapping, unless a superuser set password_required to false
 * on it. Otherwise they could use the engine's trust or peer authentication,
 * or the password file of the operating system user, under a remote user
 * name of their choosing.
 */
static PGDuckConnection *
GetExternalEngineConnection(Oid serverId, Oid userId, const char *timeZoneName)
{
	ForeignServer *server = GetForeignServer(serverId);
	Oid			userMappingId = InvalidOid;
	List	   *userOptions = GetExternalEngineUserOptions(userId, serverId,
														   &userMappingId);
	bool		passwordRequired = !superuser_arg(userId) &&
		GetBoolOption(userOptions, "password_required", true);

	if (passwordRequired && !HasOption(userOptions, "password"))
		ereport(ERROR,
				(errcode(ERRCODE_S_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED),
				 errmsg("password is required"),
				 errdetail("Non-superusers must provide a password in the user mapping.")));

	bool		keepConnection = GetBoolOption(server->options, "keep_connections", true);

	if (keepConnection)
	{
		PGDuckConnection *cachedConnection =
			TakeCachedQueryEngineConnection(serverId, userId, userMappingId,
											passwordRequired, server->servername);

		if (cachedConnection != NULL)
			return cachedConnection;
	}

	char	   *conninfo = BuildExternalEngineConninfo(server, userOptions,
													   timeZoneName);
	char	   *errorMessage = NULL;
	PGDuckConnection *connection =
		TryGetPGDuckConnectionWithConninfo(conninfo, server->servername,
										   keepConnection ? serverId : InvalidOid,
										   userId, userMappingId, &errorMessage);

	if (connection == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
				 errmsg("could not connect to server \"%s\"", server->servername),
				 errdetail_internal("%s", pchomp(errorMessage))));

	if (passwordRequired && !PQconnectionUsedPassword(connection->conn))
	{
		ReleasePGDuckConnection(connection);

		ereport(ERROR,
				(errcode(ERRCODE_S_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED),
				 errmsg("password is required"),
				 errdetail("Non-superuser cannot connect if the server does not request a password."),
				 errhint("Target server's authentication method must be changed or set the password_required=false in the user mapping attributes.")));
	}

	return connection;
}


/*
 * ConnectionHasTimeZone returns whether the connection is known to run in the
 * given TimeZone: the one that the engine reported when it started, as
 * PostgreSQL reports its TimeZone, or the one last set on it.
 */
static bool
ConnectionHasTimeZone(PGDuckConnection * connection, const char *timeZoneName)
{
	return timeZoneName != NULL && connection->timeZoneName != NULL &&
		pg_strcasecmp(connection->timeZoneName, timeZoneName) == 0;
}


/*
 * GetExternalEngineUserOptions returns the options of the user mapping of the
 * given user for the given server, falling back to the PUBLIC user mapping,
 * and sets *userMappingId to its OID. Unlike GetUserMapping, it returns NIL
 * and InvalidOid when neither exists, since a user mapping is optional for an
 * engine that does not need credentials.
 */
static List *
GetExternalEngineUserOptions(Oid userId, Oid serverId, Oid *userMappingId)
{
	HeapTuple	userMappingTuple = SearchSysCache2(USERMAPPINGUSERSERVER,
												   ObjectIdGetDatum(userId),
												   ObjectIdGetDatum(serverId));

	if (!HeapTupleIsValid(userMappingTuple))
		userMappingTuple = SearchSysCache2(USERMAPPINGUSERSERVER,
										   ObjectIdGetDatum(InvalidOid),
										   ObjectIdGetDatum(serverId));

	if (!HeapTupleIsValid(userMappingTuple))
	{
		*userMappingId = InvalidOid;
		return NIL;
	}

	*userMappingId = ((Form_pg_user_mapping) GETSTRUCT(userMappingTuple))->oid;

	bool		isNull = false;
	Datum		optionsDatum = SysCacheGetAttr(USERMAPPINGUSERSERVER,
											   userMappingTuple,
											   Anum_pg_user_mapping_umoptions,
											   &isNull);
	List	   *options = isNull ? NIL : untransformRelOptions(optionsDatum);

	ReleaseSysCache(userMappingTuple);

	return options;
}


/*
 * BuildExternalEngineConninfo returns the conninfo for connecting to the
 * given server: the options in its conninfo, followed by the libpq options
 * of the user mapping (the user, secrets such as the password, and client
 * certificates).
 *
 * We parse the server conninfo and write it back out as keyword/value pairs,
 * since it may be a URI, to which we could not append the user mapping.
 *
 * A TimeZone that is not NULL is added to the options of the server. Options
 * in the conninfo replace those of a service file and of PGOPTIONS, so without
 * them the TimeZone is added to PGOPTIONS, or left out if a service file could
 * have options.
 */
static char *
BuildExternalEngineConninfo(ForeignServer *server, List *userOptions,
							const char *timeZoneName)
{
	char	   *serverConninfo = GetStringOption(server->options, "conninfo", true);
	char	   *errorMessage = NULL;
	PQconninfoOption *connOptions = PQconninfoParse(serverConninfo, &errorMessage);

	if (connOptions == NULL)
	{
		char	   *detail = errorMessage != NULL ? pchomp(errorMessage) : "out of memory";

		PQfreemem(errorMessage);
		ereport(ERROR,
				(errcode(ERRCODE_FDW_INVALID_ATTRIBUTE_VALUE),
				 errmsg("invalid \"conninfo\" option for server \"%s\"",
						server->servername),
				 errdetail_internal("%s", detail)));
	}

	StringInfoData conninfo;

	initStringInfo(&conninfo);

	char	   *engineOptions = NULL;
	bool		namesService = getenv("PGSERVICE") != NULL;

	for (PQconninfoOption *connOption = connOptions; connOption->keyword != NULL; connOption++)
	{
		if (connOption->val == NULL)
			continue;

		if (strcmp(connOption->keyword, "options") == 0)
		{
			engineOptions = pstrdup(connOption->val);
			continue;
		}

		if (strcmp(connOption->keyword, "service") == 0)
			namesService = true;

		AppendConninfoOption(&conninfo, connOption->keyword, connOption->val);
	}

	PQconninfoFree(connOptions);

	if (timeZoneName != NULL && (engineOptions != NULL || !namesService))
	{
		const char *baseOptions = engineOptions != NULL ? engineOptions : getenv("PGOPTIONS");
		StringInfoData options;

		initStringInfo(&options);

		if (baseOptions != NULL && baseOptions[0] != '\0')
			appendStringInfo(&options, "%s ", baseOptions);

		appendStringInfoString(&options, "-c TimeZone=");

		/* the engine splits options at white space, unless escaped */
		for (const char *zoneChar = timeZoneName; *zoneChar != '\0'; zoneChar++)
		{
			if (*zoneChar == '\\' || isspace((unsigned char) *zoneChar))
				appendStringInfoChar(&options, '\\');

			appendStringInfoChar(&options, *zoneChar);
		}

		engineOptions = options.data;
	}

	if (engineOptions != NULL)
		AppendConninfoOption(&conninfo, "options", engineOptions);

	ListCell   *optionCell = NULL;

	foreach(optionCell, userOptions)
	{
		DefElem    *option = (DefElem *) lfirst(optionCell);

		if (strcmp(option->defname, "password_required") == 0)
			continue;

		AppendConninfoOption(&conninfo, option->defname, defGetString(option));
	}

	return conninfo.data;
}


/*
 * AppendConninfoOption appends keyword='value' to a conninfo string, escaping
 * backslashes and single quotes in the value.
 */
static void
AppendConninfoOption(StringInfo conninfo, const char *keyword, const char *value)
{
	if (conninfo->len > 0)
		appendStringInfoChar(conninfo, ' ');

	appendStringInfo(conninfo, "%s='", keyword);

	for (const char *valueChar = value; *valueChar != '\0'; valueChar++)
	{
		if (*valueChar == '\\' || *valueChar == '\'')
			appendStringInfoChar(conninfo, '\\');

		appendStringInfoChar(conninfo, *valueChar);
	}

	appendStringInfoChar(conninfo, '\'');
}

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

/*
 * Functions that list and close the connections that a backend keeps to the
 * external query engines of pg_lake_remote servers, as
 * postgres_fdw_get_connections() and postgres_fdw_disconnect() do for
 * postgres_fdw.
 */
#include "postgres.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"

#include "foreign/foreign.h"
#include "nodes/pg_list.h"
#include "utils/builtins.h"
#include "utils/tuplestore.h"

#include "pg_lake/pgduck/client.h"


PG_FUNCTION_INFO_V1(pg_lake_remote_get_connections);
PG_FUNCTION_INFO_V1(pg_lake_remote_disconnect);
PG_FUNCTION_INFO_V1(pg_lake_remote_disconnect_all);


/*
 * pg_lake_remote_get_connections returns, for each connection that this
 * backend keeps to an external query engine, the name of its server, which is
 * NULL once the server is dropped, the user it belongs to, whether it is still
 * valid, and whether it is in use.
 */
Datum
pg_lake_remote_get_connections(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;

	InitMaterializedSRF(fcinfo, 0);

	List	   *connections = GetQueryEngineConnectionInfo();
	ListCell   *connectionCell = NULL;

	foreach(connectionCell, connections)
	{
		QueryEngineConnectionInfo *connection = lfirst(connectionCell);
		ForeignServer *server = GetForeignServerExtended(connection->serverId,
														 FSV_MISSING_OK);
		char	   *userName = GetUserNameFromId(connection->userId, true);
		Datum		values[4];
		bool		nulls[4];

		memset(values, 0, sizeof(values));
		memset(nulls, 0, sizeof(nulls));

		if (server != NULL)
			values[0] = CStringGetTextDatum(server->servername);
		else
			nulls[0] = true;

		if (userName != NULL)
			values[1] = CStringGetTextDatum(userName);
		else
			nulls[1] = true;

		values[2] = BoolGetDatum(connection->valid);
		values[3] = BoolGetDatum(connection->inUse);

		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	PG_RETURN_VOID();
}


/*
 * pg_lake_remote_disconnect closes the idle connections that this backend
 * keeps to the external query engine of the given server, and returns whether
 * it closed any.
 */
Datum
pg_lake_remote_disconnect(PG_FUNCTION_ARGS)
{
	char	   *serverName = text_to_cstring(PG_GETARG_TEXT_PP(0));
	ForeignServer *server = GetForeignServerByName(serverName, false);

	PG_RETURN_BOOL(DisconnectQueryEngineConnections(server->serverid));
}


/*
 * pg_lake_remote_disconnect_all closes the idle connections that this backend
 * keeps to external query engines, and returns whether it closed any.
 */
Datum
pg_lake_remote_disconnect_all(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(DisconnectQueryEngineConnections(InvalidOid));
}

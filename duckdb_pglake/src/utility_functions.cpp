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

#include "duckdb.hpp"

#include "pg_lake/query_listener.hpp"
#include "pg_lake/utility_functions.hpp"
#include "duckdb/main/connection_manager.hpp"

#include <chrono>
#include <thread>

namespace duckdb {

/*
 * StatActivityFunctionData defines the bind data for pg_lake_stat_activity.
 *
 * Bind data is shared by every execution of a plan, so there is nothing to
 * keep here; the scan's own state lives in StatActivityGlobalState.
 */
struct StatActivityFunctionData : public TableFunctionData
{
};


/*
 * StatActivityGlobalState holds the per-execution state: the snapshot of
 * connections this scan is walking, how far it has got, and whether it is
 * done.  DuckDB creates it once per execution, which is exactly the lifetime
 * this state wants.
 */
struct StatActivityGlobalState : public GlobalTableFunctionState
{
	vector<shared_ptr<ClientContext>> connections;
	idx_t		offset = 0;
	bool		finished = false;
};


static unique_ptr<GlobalTableFunctionState> StatActivityInitGlobal(ClientContext &context,
																   TableFunctionInitInput &input) {
	return make_uniq<StatActivityGlobalState>();
}


/*
 * StatActivityBind implements the bind phase for pg_lake_stat_activity.
 */
static unique_ptr<FunctionData> StatActivityBind(ClientContext &context,
											     TableFunctionBindInput &input,
											     vector<LogicalType> &return_types,
											     vector<Identifier> &names) {

	/* Get the arguments */
	auto functionData = make_uniq<StatActivityFunctionData>();

	/* Set the return type */
	return_types.emplace_back(LogicalType::BIGINT);
	return_types.emplace_back(LogicalType::VARCHAR);
	return_types.emplace_back(LogicalType::TIMESTAMP);
	names.emplace_back("connection_id");
	names.emplace_back("query");
	names.emplace_back("query_start");

	return std::move(functionData);
}


/*
 * NextWord skips the whitespace and comments at pos, then returns the
 * lowercased word found there and moves pos past it.  Returns an empty
 * string when pos is not at a word.
 */
static string
NextWord(const string &query, idx_t &pos)
{
	while (pos < query.size())
	{
		if (StringUtil::CharacterIsSpace(query[pos]))
			pos++;
		else if (query.compare(pos, 2, "--") == 0)
		{
			pos = query.find('\n', pos);
			if (pos == string::npos)
				pos = query.size();
		}
		else if (query.compare(pos, 2, "/*") == 0)
		{
			/* block comments nest, as in the Postgres scanner */
			int depth = 0;

			do
			{
				if (query.compare(pos, 2, "/*") == 0)
				{
					depth++;
					pos += 2;
				}
				else if (query.compare(pos, 2, "*/") == 0)
				{
					depth--;
					pos += 2;
				}
				else
					pos++;
			} while (depth > 0 && pos < query.size());
		}
		else
			break;
	}

	idx_t wordStart = pos;

	while (pos < query.size() &&
		   (StringUtil::CharacterIsAlpha(query[pos]) || query[pos] == '_'))
		pos++;

	return StringUtil::Lower(query.substr(wordStart, pos - wordStart));
}


/*
 * QueryTextForActivity returns the form of a statement that
 * pg_lake_stat_activity may show to other sessions.
 *
 * CREATE SECRET and ALTER SECRET state credentials in their argument
 * list, so for those only the text before the argument list is kept,
 * as pgduck_server does when it logs a statement.  A SET value can be a
 * credential (s3_secret_access_key), so SET keeps only the setting name,
 * and ATTACH keeps only the verb since its path and options can hold a
 * password.
 */
static string
QueryTextForActivity(const string &query)
{
	idx_t pos = 0;
	string word = NextWord(query, pos);

	if (word == "attach")
		return query.substr(0, pos) + " <redacted>";

	if (word == "set")
	{
		/* SET [GLOBAL | SESSION | LOCAL | VARIABLE] name {= | TO} value */
		do
		{
			word = NextWord(query, pos);
		} while (word == "global" || word == "session" || word == "local" ||
				 word == "variable");

		/* NextWord stops at digits and quotes, so finish the name here */
		while (pos < query.size() &&
			   (StringUtil::CharacterIsAlphaNumeric(query[pos]) ||
				query[pos] == '_' || query[pos] == '.' || query[pos] == '"'))
			pos++;

		return query.substr(0, pos) + " = <redacted>";
	}

	if (word != "create" && word != "alter")
		return query;

	/* CREATE [OR REPLACE] [TEMPORARY | PERSISTENT] SECRET */
	do
	{
		word = NextWord(query, pos);
	} while (word == "or" || word == "replace" || word == "temporary" ||
			 word == "persistent");

	if (word != "secret")
		return query;

	/* the grammar requires an argument list, but fail closed without one */
	auto argumentsPos = query.find('(', pos);
	if (argumentsPos == string::npos)
		argumentsPos = pos;

	return query.substr(0, argumentsPos) + "(<redacted>)";
}


/*
 * StatActivityExecute implements the execution for pg_lake_stat_activity.
 *
 * We are iterating connections from a thread that is not the one running
 * any of the inspected sessions.  Two pieces of inspected state need
 * care:
 *
 * 1. The PgLakeQueryListener's query string and start timestamp are
 *    mutated on every QueryBegin / QueryEnd on the session's own thread.
 *    GetActiveQuery reads them under the listener's mutex and returns
 *    false when no query is active, so sessions that start or end a
 *    query mid-iteration are simply skipped.
 *
 * 2. ClientContext::ExecutionIsFinished is not safe to call from another
 *    thread: it reads the ClientContext's active_query unique_ptr, which
 *    the owning session resets in QueryEnd.  We previously used it as a
 *    cheap "is a query running" probe; the listener's GetActiveQuery
 *    already answers that question safely, so the ExecutionIsFinished
 *    call is removed.
 *
 * connectionId is set once at session initialization and never modified
 * afterwards, so it is safe to read directly.
 */
static void StatActivityExec(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &globalState = data_p.global_state->Cast<StatActivityGlobalState>();
	if (globalState.finished)
		return;

	/* Do the work */
	if (globalState.offset == 0)
	{
		ConnectionManager &connectionManager = context.db->GetConnectionManager();
		globalState.connections = connectionManager.GetConnectionList();
	}

	/* Set return values */
	idx_t rowsInChunk = 0;
	while (globalState.offset < globalState.connections.size() && rowsInChunk < STANDARD_VECTOR_SIZE) {
		shared_ptr<ClientContext> connection = globalState.connections[globalState.offset];

		if (connection)
		{
			shared_ptr<PgLakeQueryListener> queryListener =
				connection->registered_state->Get<PgLakeQueryListener>("pg_lake_query_listener");

			string activeQuery;
			timestamp_t activeStart;

			if (queryListener && queryListener->GetActiveQuery(activeQuery, activeStart))
			{
				output.SetValue(0, rowsInChunk, Value::BIGINT(queryListener->connectionId));
				output.SetValue(1, rowsInChunk, Value(QueryTextForActivity(activeQuery)));
				output.SetValue(2, rowsInChunk, Value::TIMESTAMP(activeStart));

				rowsInChunk++;
			}
		}

		globalState.offset++;
	}

	output.SetCardinality(rowsInChunk);

	if (globalState.offset == globalState.connections.size())
		globalState.finished = true;
}


/*
 * QueryProgressFunctionData defines the bind data for pg_lake_query_progress.
 *
 * Bind data is shared by every execution of a plan -- a prepared statement
 * binds once and executes many times -- so it only holds what the argument
 * determined, and nothing the scan mutates.
 */
struct QueryProgressFunctionData : public TableFunctionData
{
	int64_t targetConnectionId = 0;
	bool haveTargetConnectionId = false;
};


/*
 * QueryProgressGlobalState holds the per-execution state: whether this scan
 * has already produced its single row.  This belongs in the global state
 * rather than in bind data, because DuckDB creates it once per execution.
 */
struct QueryProgressGlobalState : public GlobalTableFunctionState
{
	bool finished = false;
};


static unique_ptr<GlobalTableFunctionState> QueryProgressInitGlobal(ClientContext &context,
																	TableFunctionInitInput &input) {
	return make_uniq<QueryProgressGlobalState>();
}


/*
 * QueryProgressBind implements the bind phase for pg_lake_query_progress.
 *
 * Takes a connection identifier and returns at most one row, with the
 * cumulative progress that DuckDB's executor publishes on
 * ClientContext::query_progress for the matching session. This is the
 * same value DuckDB's progress bar would display, exposed so that a
 * monitor connection can read it for any session by id.
 *
 * What the percentage measures.  The aggregator walks the executor's
 * pipelines and reads progress from each scan operator that registered
 * a table_scan_progress callback (postgres_scan, parquet_scan, csv read,
 * and so on).  It does not look at sinks (COPY TO, parquet
 * writer, S3 multipart upload finalize) or post-scan operators
 * (sort, join, aggregate beyond their input scans).  The number is
 * therefore "how much of the source has been read", not "how much of
 * the wall-clock work is left".  In particular for COPY (SELECT FROM
 * postgres_scan(...)) TO ... the bar can sit pinned near 100% while
 * the destination side is still flushing.
 *
 * The fields are populated by the executor only for sessions where
 * enable_progress_bar is on, which pgduck turns on by default in
 * duckdb_pglake_init_connection.  wait_time decides when the bar starts
 * printing, not when the aggregator runs, so the numbers are live from
 * the first executor task onwards.  A session that has disabled the bar
 * (`SET enable_progress_bar = false`) reports percentage = -1 with
 * rows_processed and total_rows_to_process both 0, and a plan whose
 * sources register no progress callback (range is one) leaves the
 * numbers frozen at the executor's first estimate.  We surface those raw
 * values without filtering.  If the requested connection_id is NULL, or
 * no session has it, or the matching session has no active query, the
 * result is empty.
 */
static unique_ptr<FunctionData> QueryProgressBind(ClientContext &context,
												  TableFunctionBindInput &input,
												  vector<LogicalType> &return_types,
												  vector<Identifier> &names) {
	auto functionData = make_uniq<QueryProgressFunctionData>();

	/*
	 * A NULL argument reaches bind as a NULL constant, and GetValue on it
	 * throws InternalException, which pgduck_server treats as unrecoverable
	 * and answers by terminating the server.  Treat NULL the way SQL would:
	 * it matches no session, so the function returns no rows.
	 */
	if (!input.inputs[0].IsNull())
	{
		functionData->targetConnectionId = input.inputs[0].GetValue<int64_t>();
		functionData->haveTargetConnectionId = true;
	}

	return_types.emplace_back(LogicalType::DOUBLE);
	return_types.emplace_back(LogicalType::BIGINT);
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("percentage");
	names.emplace_back("rows_processed");
	names.emplace_back("total_rows_to_process");

	return std::move(functionData);
}


/*
 * QueryProgressExec implements the execution for pg_lake_query_progress.
 *
 * Like pg_lake_stat_activity, this iterates the connection list from a
 * thread other than the one running the inspected sessions, so it must
 * not touch per-session state that the owning thread mutates.  We match
 * on connectionId (set once at init, safe to read directly) and gate on
 * the listener's thread-safe IsQueryActive() rather than the raw
 * isQueryActive field, and we do not call ClientContext::
 * ExecutionIsFinished() -- that reads the active_query unique_ptr the
 * owning session resets in QueryEnd and is the cross-thread deref behind
 * issue #148.
 *
 * GetQueryProgress itself returns a copy of the QueryProgress struct,
 * whose fields are atomic, so it is safe to call from another thread.
 * The same pattern is used by DuckDB's own C API entry point
 * duckdb_query_progress.
 */
static void QueryProgressExec(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &functionData = data_p.bind_data->Cast<QueryProgressFunctionData>();
	auto &globalState = data_p.global_state->Cast<QueryProgressGlobalState>();

	if (globalState.finished)
		return;
	globalState.finished = true;

	if (!functionData.haveTargetConnectionId)
	{
		output.SetCardinality(0);
		return;
	}

	ConnectionManager &connectionManager = context.db->GetConnectionManager();
	vector<shared_ptr<ClientContext>> connections = connectionManager.GetConnectionList();

	for (auto &connection : connections)
	{
		if (!connection)
			continue;

		shared_ptr<PgLakeQueryListener> queryListener =
			connection->registered_state->Get<PgLakeQueryListener>("pg_lake_query_listener");

		if (!queryListener || queryListener->connectionId != functionData.targetConnectionId)
			continue;

		if (!queryListener->IsQueryActive())
			continue;

		QueryProgress progress = connection->GetQueryProgress();

		output.SetValue(0, 0, Value::DOUBLE(progress.GetPercentage()));
		output.SetValue(1, 0, Value::BIGINT(progress.GetRowsProcessed()));
		output.SetValue(2, 0, Value::BIGINT(progress.GetTotalRowsToProcess()));
		output.SetCardinality(1);
		return;
	}

	output.SetCardinality(0);
}


/*
 * Implementation of the pg_lake_connection_id scalar function.
 *
 * Returns the connection identifier assigned by pgduck_server to the
 * current session. This is the same value libpq's PQbackendPID returns
 * to a client connected to pgduck, and the same value reported in the
 * connection_id column of pg_lake_stat_activity. Pass it to
 * pg_lake_query_progress(connection_id) to read the executor's progress
 * for this session from another connection.
 */
static void
ConnectionIdScalarFun(DataChunk &args, ExpressionState &state, Vector &result) {
	ClientContext &context = state.GetContext();
	shared_ptr<PgLakeQueryListener> queryListener =
		context.registered_state->Get<PgLakeQueryListener>("pg_lake_query_listener");

	int64_t connectionId = queryListener ? queryListener->connectionId : 0;

	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::GetData<int64_t>(result)[0] = connectionId;
}


/*
 * Implementation of the pg_lake_sleep scalar function.
 */
static void
SleepScalarFun(DataChunk &args, ExpressionState &state, Vector &result) {
	ClientContext &context = state.GetContext();
	auto &sleepVector = args.data[0];

	UnaryExecutor::Execute<double, bool>(
		sleepVector, result, args.size(),
		[&](double totalSleepSeconds) {
			int64_t elapsed = 0;
			int64_t totalSleepMillis = (int64_t) (totalSleepSeconds * 1000.);

			const int64_t SLICE_MS = 10;
			auto start = std::chrono::steady_clock::now();

			/* do small sleeps and check for interrupts */
			while (elapsed < totalSleepMillis) {
				if (context.IsInterrupted())
					throw InterruptException();

				const auto remaining = totalSleepMillis - elapsed;
				const auto singleSleepMillis = remaining < SLICE_MS ? remaining : SLICE_MS;
				std::this_thread::sleep_for(std::chrono::milliseconds(singleSleepMillis));

				elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
			}

			return true;
		}
	);
}


/*
 * RegisterFunctions registers the SQL utility functions.
 */
void
PgLakeUtilityFunctions::RegisterFunctions(ExtensionLoader &loader)
{
	/* pg_lake_stat_activity function definition */
	{
		TableFunctionSet pg_lake_stat_activity("pg_lake_stat_activity");

		/* pg_lake_stat_activity() */
		pg_lake_stat_activity.AddFunction(
			TableFunction({},
						  StatActivityExec, StatActivityBind, StatActivityInitGlobal));

	    loader.RegisterFunction(pg_lake_stat_activity);
	}

	/* pg_lake_sleep function definition */
	{
		ScalarFunction pg_lake_sleep=
			ScalarFunction("pg_lake_sleep",
						   {LogicalType::DOUBLE},
						   LogicalType::BOOLEAN,
						   SleepScalarFun);

		pg_lake_sleep.SetFallible();
		loader.RegisterFunction(pg_lake_sleep);
	}

	/* pg_lake_query_progress function definition */
	{
		TableFunctionSet pg_lake_query_progress("pg_lake_query_progress");

		pg_lake_query_progress.AddFunction(
			TableFunction({LogicalType::BIGINT},
						  QueryProgressExec, QueryProgressBind, QueryProgressInitGlobal));

		loader.RegisterFunction(pg_lake_query_progress);
	}

	/* pg_lake_connection_id function definition */
	{
		ScalarFunction pg_lake_connection_id =
			ScalarFunction("pg_lake_connection_id",
						   {},
						   LogicalType::BIGINT,
						   ConnectionIdScalarFun);

		loader.RegisterFunction(pg_lake_connection_id);
	}
}

}

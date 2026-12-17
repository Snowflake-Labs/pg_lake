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

#pragma once

#include "nodes/pg_list.h"
#include "pg_lake/data_file/data_file_stats.h"

extern PGDLLEXPORT void ExecuteCommandsInParallelInPGDuck(List *commandList, int32 maxActiveExecutions);

/*
 * Runs each COPY ... TO ... WITH (return_stats) command on its own pgduck
 * connection, at most maxActive at once, and returns one StatsCollector per
 * command, in list order, with file-level stats only (no column stats).
 * Raises on the first failure; the transaction or subtransaction abort
 * cancels and closes the other connections.
 *
 * Precondition: every command is a Parquet or Iceberg COPY ... TO built by
 * BuildCopyToCommand, so it carries return_stats. The function sees only
 * command strings and cannot check this itself.
 */
extern PGDLLEXPORT StatsCollector * *ExecuteCopyToCommandsInParallelInPGDuck(List *copyCommands,
																			 int32 maxActive);

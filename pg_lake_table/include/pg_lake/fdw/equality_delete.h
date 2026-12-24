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

#include "pg_lake/fdw/snapshot.h"
#include "pg_lake/parquet/field.h"
#include "pg_lake/pgduck/read_data.h"

extern PGDLLEXPORT bool EnableEqualityDeleteValidation;
extern PGDLLEXPORT void ValidateEqualityDeleteFiles(List *deleteScans);

/* Files with one canonical equality ID set, after applicability filtering. */
typedef ReadDataEqualityDeleteScan PgLakeEqualityDeleteScan;

/* Each retained data file occurs in exactly one group. */
typedef struct PgLakeEqualityDeleteReadGroup
{
	List	   *fileScans;
	List	   *deleteScans;
}			PgLakeEqualityDeleteReadGroup;

extern List *PlanIcebergEqualityDeletes(IcebergTableMetadata * metadata,
										List *dataFiles, List *deleteFiles,
										List *fileScans, List **equalityDeleteScans);
extern bool EqualityReadGroupsCoverFileScans(List *groups, List *fileScans);
extern PGDLLEXPORT char *EqualityDeleteReadQuery(List *groups, List *positionDeletePaths,
												 CopyDataCompression compression,
												 TupleDesc tupleDesc, List *options,
												 DataFileSchema * schema,
												 DataFileSchema * columnNameSchema,
												 int readFlags);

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

#include "postgres.h"

#include "pg_lake/data_file/data_files.h"
#include "pg_lake/iceberg/api.h"

extern PGDLLEXPORT void SetIcebergDataFileStats(const DataFileStats * dataFileStats,
												int64_t *recordCount,
												int64_t *fileSizeInBytes,
												ColumnBound * *lowerBounds,
												size_t *nLowerBounds,
												ColumnBound * *upperBounds,
												size_t *nUpperBounds,
												ColumnStat * *nanValueCounts,
												size_t *nNanValueCounts,
												ColumnStat * *nullValueCounts,
												size_t *nNullValueCounts);
extern PGDLLEXPORT unsigned char *IcebergSerializeColumnBoundText(char *columnBoundText,
																  Field * field,
																  size_t *binaryLen);
extern PGDLLEXPORT bool CanSerializeColumnBound(char *boundText, Field * field);
extern PGDLLEXPORT bool ShouldWriteColumnBounds(LeafField * leafField);
extern PGDLLEXPORT Datum ColumnBoundDatum(char *columnBoundText, PGType pgType);
extern PGDLLEXPORT List *GetIcebergDataFileColumnStats(DataFile * dataFile, List *leafFields);

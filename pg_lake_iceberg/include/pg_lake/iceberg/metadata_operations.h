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

#include "datatype/timestamp.h"
#include "nodes/pg_list.h"

#include "pg_lake/iceberg/metadata_spec.h"

extern PGDLLEXPORT List *ApplyIcebergMetadataChanges(Oid relationId, List *metadataOperations, List *allTransforms, int maxSnapshotAgeInSecs, bool isVerbose);
extern PGDLLEXPORT List *BuildSnapshotOnExternalTableMetadata(Oid relationId,
															  IcebergTableMetadata * metadata,
															  List *metadataOperations,
															  List *allTransforms);
extern PGDLLEXPORT IcebergTableMetadata * GetWritableRestCatalogTableMetadata(Oid relationId, char **metadataLocation);
extern PGDLLEXPORT void QueueSupersededRestCatalogMetadata(IcebergTableMetadata * metadata,
														   Oid relationId, TimestampTz orphanedAt);
extern PGDLLEXPORT void TryQueueSupersededRestCatalogMetadataOnDrop(Oid relationId);
extern PGDLLEXPORT bool ShouldSkipMetadataChangeToIceberg(List *metadataOperationTypes);
extern PGDLLEXPORT List *GetMetadataOperationTypes(List *metadataOperations);

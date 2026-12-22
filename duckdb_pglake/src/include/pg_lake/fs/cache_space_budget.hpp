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
 * The free space side of file cache management: the byte budget only counts
 * finalized cache files, while the cache file system also holds files being
 * staged, the cache's directories, and space reserved for root, so the cache
 * file system can fill up before the cache reaches its byte budget. This is
 * what cache management uses to see that coming.
 */

#pragma once

#include "duckdb.hpp"

namespace duckdb {

/*
 * Number of bytes that cache management keeps available on the cache file
 * system, or MIN_FREE_CACHE_SPACE_AUTO to derive it from the file system.
 */
extern const string MIN_FREE_CACHE_SPACE_SETTING;
extern const string MIN_FREE_CACHE_SPACE_AUTO;

/*
 * SpaceBudget is what a round of cache management knows about the space on the
 * cache file system: what it found there, and how much we want to keep
 * available.
 *
 * A floor of 0 means we manage the cache by its byte budget only, either
 * because we could not ask the file system, or because
 * pg_lake_min_free_cache_space turned free space management off.
 */
struct SpaceBudget
{
	/* what the cache file system reported at the start of the round */
	int64_t freeBytes = 0;
	int64_t totalBytes = 0;

	/* bytes we want to keep available on the cache file system */
	int64_t floor = 0;

	/*
	 * Deficit returns the number of bytes we are short of the floor, and a
	 * number <= 0 when we are not low on space.
	 */
	int64_t Deficit() const
	{
		return floor - freeBytes;
	}
};

void CheckMinFreeCacheSpace(ClientContext &context, SetScope scope,
							Value &value);
SpaceBudget GetSpaceBudget(ClientContext &context, const string &cacheDir);
int64_t GetCacheSpaceLimit(SpaceBudget budget, int64_t totalCacheSize);
void LogSpacePressure(const string &cacheDir, SpaceBudget budget,
					  int64_t spaceLimit, int64_t totalCacheSize,
					  int64_t evictedFiles, bool cacheCannotRelieve);

} // namespace duckdb

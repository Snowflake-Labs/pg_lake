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

#include <sys/statvfs.h>
#include <inttypes.h>
#include <errno.h>
#include <string.h>

#include "duckdb.hpp"
#include "duckdb/common/operator/cast_operators.hpp"

#include "pg_lake/fs/cache_space_budget.hpp"
#include "pg_lake/utils/pgduck_log_utils.h"

namespace duckdb {

/*
 * Number of bytes that cache management keeps available on the cache file
 * system, or MIN_FREE_CACHE_SPACE_AUTO to derive it from the file system.
 */
const string MIN_FREE_CACHE_SPACE_SETTING = "pg_lake_min_free_cache_space";
const string MIN_FREE_CACHE_SPACE_AUTO = "AUTO";

/*
 * How AUTO is represented once pg_lake_min_free_cache_space has been parsed, so
 * that the number of bytes to keep available is a single int64_t. Not a value
 * anybody can set: the setting takes AUTO or a non-negative number of bytes,
 * where 0 turns free space management off.
 */
static const int64_t MIN_FREE_SPACE_AUTO = -1;

/*
 * By default, we keep 1/DEFAULT_FREE_SPACE_FRACTION of the cache file system
 * available, bounded by DEFAULT_MAX_FREE_SPACE.
 *
 * What fills the cache file system behind the byte budget's back is mostly
 * cache-on-write, which stages and finalizes files between two rounds of cache
 * management, so the floor is headroom for what a few seconds of writes add.
 * That grows with the cache, but not without bound.
 */
static const int64_t DEFAULT_FREE_SPACE_FRACTION = 10;
static const int64_t DEFAULT_MAX_FREE_SPACE = 10LL * 1024 * 1024 * 1024;


/*
 * TryParseMinFreeSpace interprets a value of pg_lake_min_free_cache_space: the
 * string AUTO, which comes back as MIN_FREE_SPACE_AUTO, or a non-negative
 * number of bytes. Anything else is not a floor we can act on.
 */
static bool
TryParseMinFreeSpace(const string &value, int64_t &minFreeSpace)
{
	if (StringUtil::CIEquals(value, MIN_FREE_CACHE_SPACE_AUTO))
	{
		minFreeSpace = MIN_FREE_SPACE_AUTO;
		return true;
	}

	if (!TryCast::Operation<string_t, int64_t>(string_t(value), minFreeSpace))
		return false;

	return minFreeSpace >= 0;
}


/*
 * CheckMinFreeCacheSpace rejects values of pg_lake_min_free_cache_space that we
 * cannot act on, at SET time rather than on the next round of cache management.
 */
void
CheckMinFreeCacheSpace(ClientContext &context, SetScope scope, Value &value)
{
	if (value.IsNull())
		throw InvalidInputException(MIN_FREE_CACHE_SPACE_SETTING +
									" cannot be NULL");

	int64_t minFreeSpace;

	if (!TryParseMinFreeSpace(value.ToString(), minFreeSpace))
		throw InvalidInputException(MIN_FREE_CACHE_SPACE_SETTING +
									" must be a non-negative number of bytes, or " +
									MIN_FREE_CACHE_SPACE_AUTO +
									" to derive it from the cache file system");
}


/*
 * GetMinFreeSpace returns the number of bytes to keep available on the cache
 * file system according to pg_lake_min_free_cache_space, falling back to AUTO
 * when somebody managed to unset it.
 */
static int64_t
GetMinFreeSpace(ClientContext &context)
{
	Value setting;
	int64_t minFreeSpace;

	if (!context.TryGetCurrentSetting(MIN_FREE_CACHE_SPACE_SETTING, setting) ||
		setting.IsNull() ||
		!TryParseMinFreeSpace(setting.ToString(), minFreeSpace))
		return MIN_FREE_SPACE_AUTO;

	return minFreeSpace;
}


/*
 * TryGetSpaceStats reports the number of available and total bytes on the file
 * system that contains the given path.
 *
 * f_bavail is what is available to us, which excludes the blocks that the file
 * system reserves for root (5% by default on ext4). pgduck_server does not run
 * as root, so those blocks are not ours to fill.
 */
static bool
TryGetSpaceStats(const string &path, int64_t &freeBytes, int64_t &totalBytes)
{
	struct statvfs stats;

	if (statvfs(path.c_str(), &stats) < 0)
	{
		/* we run every few seconds, so once is enough to notice */
		static bool loggedStatvfsFailure = false;

		if (!loggedStatvfsFailure)
		{
			PGDUCK_SERVER_WARN("could not determine the available space on the "
							   "file system of %s, managing the cache by its "
							   "size only: %s",
							   path.c_str(), strerror(errno));
			loggedStatvfsFailure = true;
		}

		return false;
	}

	uint64_t blockSize = (uint64_t) stats.f_frsize;
	uint64_t availableBlocks = (uint64_t) stats.f_bavail;
	uint64_t totalBlocks = (uint64_t) stats.f_blocks;

	/* reject what we cannot represent, while the numbers are still unsigned */
	if (blockSize == 0 || totalBlocks == 0 ||
		totalBlocks > (uint64_t) INT64_MAX / blockSize ||
		availableBlocks > totalBlocks)
		return false;

	freeBytes = (int64_t) (availableBlocks * blockSize);
	totalBytes = (int64_t) (totalBlocks * blockSize);

	return true;
}


/*
 * GetSpaceBudget determines how much space this round of cache management has
 * to work with: what the cache file system reports, and the floor we want to
 * stay above.
 */
SpaceBudget
GetSpaceBudget(ClientContext &context, const string &cacheDir)
{
	SpaceBudget budget;

	int64_t minFreeSpace = GetMinFreeSpace(context);

	if (minFreeSpace == 0)
		/* free space management is off */
		return budget;

	if (!TryGetSpaceStats(cacheDir, budget.freeBytes, budget.totalBytes))
		/* manage the cache by its size only */
		return budget;

	if (minFreeSpace == MIN_FREE_SPACE_AUTO)
	{
		minFreeSpace = budget.totalBytes / DEFAULT_FREE_SPACE_FRACTION;

		if (minFreeSpace > DEFAULT_MAX_FREE_SPACE)
			minFreeSpace = DEFAULT_MAX_FREE_SPACE;
	}

	budget.floor = minFreeSpace;

	return budget;
}


/*
 * GetCacheSpaceLimit returns the size the cache can have without taking the
 * cache file system below the floor, given that the finalized cache files
 * currently take totalCacheSize bytes, or INT64_MAX when there is no floor.
 *
 * Evicting a cache file gives its bytes back to the file system, so the cache
 * can grow by what is available above the floor, or has to shrink by what we
 * are short of it.
 *
 * As with inodes, the cache file system is not necessarily ours alone, and
 * when the cache cannot get us back above the floor by itself, emptying it
 * would throw away a cache we can still read from and leave us just as low on
 * space. In that case we keep the cache at its current size: it does not grow,
 * but recently used files can still take the place of older ones.
 */
int64_t
GetCacheSpaceLimit(SpaceBudget budget, int64_t totalCacheSize)
{
	if (budget.floor <= 0)
		return INT64_MAX;

	int64_t deficit = budget.Deficit();

	if (deficit > totalCacheSize)
		return totalCacheSize;

	return totalCacheSize - deficit;
}


/*
 * LogSpacePressure reports a round of cache management that ran while the
 * cache file system was low on space, which means something besides finalized
 * cache files is taking up the space, or the byte budget is set too high for
 * the cache file system.
 */
void
LogSpacePressure(const string &cacheDir, SpaceBudget budget,
				 int64_t spaceLimit, int64_t totalCacheSize,
				 int64_t evictedFiles, bool cacheCannotRelieve)
{
	PGDUCK_SERVER_LOG("cache directory %s is low on space: %" PRIu64
					  "/%" PRIu64 " bytes available, keeping %" PRIu64
					  " available; limiting the cache to %" PRIu64
					  " bytes, evicted %" PRIu64 " files this round, cache now %"
					  PRIu64 " bytes%s",
					  cacheDir.c_str(),
					  (uint64_t) budget.freeBytes,
					  (uint64_t) budget.totalBytes,
					  (uint64_t) budget.floor,
					  (uint64_t) spaceLimit,
					  (uint64_t) evictedFiles,
					  (uint64_t) totalCacheSize,
					  cacheCannotRelieve ?
					  "; cache files alone cannot free enough space, so the "
					  "cache is not growing" : "");
}

} // namespace duckdb

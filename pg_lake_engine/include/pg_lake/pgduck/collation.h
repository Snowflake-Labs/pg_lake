/*
 * Collation compatibility helpers for query pushdown.
 */
#ifndef PG_LAKE_PGDUCK_COLLATION_H
#define PG_LAKE_PGDUCK_COLLATION_H

#include "postgres.h"
#include "utils/pg_locale.h"

static inline bool
IsCCtypeCollation(Oid collation)
{
	if (!OidIsValid(collation))
		return false;

#if PG_VERSION_NUM >= 180000
	return pg_newlocale_from_collation(collation)->ctype_is_c;
#else
	return lc_ctype_is_c(collation);
#endif
}

#endif

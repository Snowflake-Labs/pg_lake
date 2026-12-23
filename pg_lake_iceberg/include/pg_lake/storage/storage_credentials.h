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
 * storage_credentials.h
 *
 * Resolves the credentials needed to reach a relation's storage and
 * reconciles them into pgduck_server as scoped DuckDB secrets.
 *
 * Credentials come from an Iceberg REST catalog, so this lives with the
 * rest of the catalog code rather than in pg_lake_engine: the engine
 * offers the mechanism for creating a scoped secret (see
 * pg_lake/pgduck/vended_secrets.h) and knows nothing of catalogs, and
 * every caller here sits at or above pg_lake_iceberg.
 *
 * Resolution is a pull, not a push.  EnsureStorageCredentialsForRelation
 * is called where a storage path is about to be touched; it resolves the
 * credentials on demand -- issuing a REST loadTable on a cache miss --
 * and reconciles the secret set, (re)pushing fresh credentials and
 * dropping secrets the catalog no longer vends.  Resolving at the point
 * of use, rather than pushing from a cache that something has to
 * remember to warm, is what makes each storage entry point covered by
 * construction.
 *
 * Only read-only and unmanaged REST tables are served; see
 * IcebergProvideStorageCredentials for why internal writable tables wait.
 *
 * Three limitations are inherent to a shared pgduck_server holding global,
 * in-memory secrets:
 *
 *  1. pgduck_server restart.  A backend tracks the secrets it pushed and
 *     skips a re-push while the cached expiry is still safe.  If
 *     pgduck_server restarts, those secrets are gone while the backend
 *     still believes them present, so scans can fail with HTTP 403 until
 *     the next reconcile that has other work -- bounded by the credential
 *     TTL (<=1h for STS).  Closing this needs either a pgduck boot-id
 *     handshake (free on connect) or treating a storage 403 as a signal to
 *     re-push.  The file cache survives a restart while the secrets do
 *     not, so a later withdrawal that finds no secret to drop leaves files
 *     cached before the restart in place.
 *
 *  2. Same-scope, multi-principal selection.  DuckDB selects a secret by
 *     longest-matching SCOPE, not by name.  Principal-scoped secret names
 *     stop one backend from clobbering another's secret, but two secrets
 *     with the *same* scope and different credentials (two roles, one S3
 *     prefix) are ambiguous to DuckDB's tie-break.
 *
 *  3. Secrets other backends pushed.  A secret outlives the backend that
 *     pushed it and serves every scan of its scope, whatever the
 *     principal, so while a catalog vends nothing for a table, each
 *     resolution of the table drops all the secrets that catalog's server
 *     vended at or below the table root, whoever pushed them.  Should the
 *     catalog vend again, the backends that pushed them still believe
 *     them present, as in 1; a table whose root lies under the withdrawn
 *     one loses its secrets too; and secrets another server vended for the
 *     same storage are left alone.
 */

#ifndef PG_LAKE_STORAGE_CREDENTIALS_H
#define PG_LAKE_STORAGE_CREDENTIALS_H

#include "postgres.h"

#include "datatype/timestamp.h"
#include "nodes/pg_list.h"
#include "pg_lake/pgduck/vended_secrets.h"

/*
 * One credential and the storage prefix it authorizes.  A REST
 * "storage-credentials" array can yield several of these per table, so
 * resolution returns a List<StorageCredential *>.
 *
 * secretId is the stable identity used to name the pgduck_server
 * secret.  It MUST incorporate the user-mapping OID, so that two roles
 * vended different credentials for the same table do not collide on a
 * single secret, and the scope, so that two credentials of the same
 * table do not overwrite each other.
 *
 * IcebergProvideStorageCredentials returns freshly-allocated copies (not
 * pointers into the credential cache), because the caller may run
 * syscache lookups between resolving and using these values.
 *
 * Only the fields of provider are set; see VendedSecret for what each
 * provider's fields mean.
 */
typedef struct StorageCredential
{
	VendedStorageProvider provider;
	Oid			serverOid;		/* iceberg_catalog server OID */
	char	   *secretId;		/* identity, e.g.
								 * "<umOid>/<catalog>/<ns>/<table>/<scope>" */
	char	   *scopePrefix;	/* normalized storage scope, trailing '/' */

	/* S3 */
	char	   *accessKeyId;
	char	   *secretAccessKey;
	char	   *sessionToken;	/* NULL for non-STS credentials */
	char	   *region;			/* NULL when the catalog omits it */
	char	   *urlStyle;		/* "path"/"vhost"; NULL -> inherit */

	/* Azure */
	char	   *accountName;
	char	   *sasToken;
	char	   *blobEndpoint;	/* NULL -> public cloud for accountName */
	char	   *dfsEndpoint;	/* NULL -> public cloud for accountName */

	TimestampTz expiresAt;		/* 0 when the catalog gave no expiry */

	/*
	 * The catalog vends nothing for the table any more, so every secret of
	 * the server at or below scopePrefix is dropped, whoever pushed it.  Only
	 * serverOid and scopePrefix are set.
	 */
	bool		withdrawn;
}			StorageCredential;

/*
 * EnsureStorageCredentialsForRelation reconciles the pgduck_server
 * secrets for the given relation against what the catalog currently
 * vends: it (re)pushes fresh credentials and drops secrets the catalog
 * no longer returns.  Best-effort: a failure to resolve (e.g. a
 * transient OAuth error) never aborts the caller's statement -- the
 * storage operation itself will fail authoritatively if a credential was
 * truly required.
 */
extern PGDLLEXPORT void EnsureStorageCredentialsForRelation(Oid relationId);

/*
 * ForgetStorageCredentials drops the secrets pushed for the relation, by
 * this backend or another.  Call it once the relation's storage no longer
 * needs to be reached, which for a read-only table is the moment it is
 * dropped: it owns none of the files it reads, so its drop queues no
 * deletes.  Left behind, an expired secret would still win DuckDB's
 * longest-scope match for everything under that prefix.
 *
 * Another backend's secrets are found through the catalog, so they are
 * dropped only when vending is on and the catalog can be reached.
 */
extern PGDLLEXPORT void ForgetStorageCredentials(Oid relationId);

#endif							/* PG_LAKE_STORAGE_CREDENTIALS_H */

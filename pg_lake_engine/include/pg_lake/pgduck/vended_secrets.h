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

#ifndef PGDUCK_VENDED_SECRETS_H
#define PGDUCK_VENDED_SECRETS_H

#include "postgres.h"
#include "pg_lake/pgduck/client.h"

/*
 * The storage a vended credential is for.  S3 is zero so that a
 * credential built without saying keeps meaning what it always has.
 */
typedef enum VendedStorageProvider
{
	VENDED_STORAGE_S3 = 0,
	VENDED_STORAGE_AZURE
}			VendedStorageProvider;

/*
 * VendedSecret describes one scoped secret to (re)create in
 * pgduck_server.  The credential fields are supplied by the caller
 * (ultimately from the REST catalog loadTable response), and only the
 * ones belonging to provider are read.
 *
 * For S3, the endpoint and SSL setting always come from the
 * pre-existing (non-vended) S3 secret that covers the same bucket, or
 * DuckDB's AWS default when there is none, never from the catalog.
 * urlStyle carries the catalog-provided addressing style, and left NULL
 * is inherited the same way.
 *
 * For Azure, a SAS token for one storage account.  blobEndpoint /
 * dfsEndpoint are used as the caller resolved them, and left NULL they
 * default to the public cloud for accountName.
 */
typedef struct VendedSecret
{
	VendedStorageProvider provider;
	Oid			serverOid;		/* iceberg_catalog server OID */
	const char *secretId;		/* identity the secret's name is derived from;
								 * see GenerateVendedSecretName */
	const char *scope;			/* normalized storage scope (trailing '/') */

	/* S3 */
	const char *accessKeyId;
	const char *secretAccessKey;
	const char *sessionToken;	/* NULL for non-STS credentials */
	const char *region;			/* NULL when the catalog omits it */
	const char *urlStyle;		/* "path"/"vhost"; NULL -> inherit */

	/* Azure */
	const char *accountName;
	const char *sasToken;
	const char *blobEndpoint;	/* NULL -> public cloud for accountName */
	const char *dfsEndpoint;	/* NULL -> public cloud for accountName */
}			VendedSecret;

/*
 * PushVendedSecretToPGDuck creates or replaces a DuckDB scoped secret
 * for vended credentials.  The call is mutating on purpose: it issues
 * CREATE OR REPLACE SECRET, so callers should treat this as a write, not
 * a getter.
 *
 * The secret itself belongs to the pgduck_server instance rather than to
 * conn: DuckDB's temporary secrets are process-wide, so every connection
 * sees it and it outlives the one that created it.  conn is here only so
 * that a caller with several secrets to push spends one connection on
 * them instead of one each.
 *
 * The secret name is deterministic (see GenerateVendedSecretName).
 * Keeping the name independent of the scope makes CREATE OR REPLACE
 * idempotent as credentials rotate and lets the drop below reconstruct
 * the name without the credentials.  The secret's SCOPE is set to
 * secret->scope (what the credential is good for) so DuckDB's secret
 * manager automatically selects it for matching URLs.
 */
extern PGDLLEXPORT void PushVendedSecretToPGDuck(PGDuckConnection * conn,
												 const VendedSecret * secret);

/*
 * VendedSecretNamesPresentInPGDuck returns those of the given secret names
 * that pgduck_server still holds.
 */
extern PGDLLEXPORT List *VendedSecretNamesPresentInPGDuck(PGDuckConnection * conn,
														  List *secretNames);

/*
 * DropVendedSecretFromPGDuck removes a previously-created vended secret
 * from DuckDB.  Safe to call even if the secret does not exist.
 */
extern PGDLLEXPORT void DropVendedSecretFromPGDuck(PGDuckConnection * conn,
												   Oid serverOid,
												   const char *secretId);

/*
 * DropVendedSecretsUnderScopeFromPGDuck removes every vended secret of
 * the given server in the current database whose scope lies at or below
 * scopePrefix, whichever backend pushed it, and returns the names of
 * those it dropped.
 */
extern PGDLLEXPORT List *DropVendedSecretsUnderScopeFromPGDuck(PGDuckConnection * conn,
															   Oid serverOid,
															   const char *scopePrefix);

/*
 * EvictCachedFilesUnderScopeFromPGDuck removes every file at or below
 * scopePrefix from pgduck_server's file cache.  A no-op when caching is
 * disabled.
 */
extern PGDLLEXPORT void EvictCachedFilesUnderScopeFromPGDuck(PGDuckConnection * conn,
															 const char *scopePrefix);

/*
 * GenerateVendedSecretName produces the deterministic secret name for
 * the given server OID and stable per-table secret identity.  The name
 * is scoped to the current database so secrets pushed by backends of
 * different databases (which share one pgduck_server) never collide.
 */
extern PGDLLEXPORT char *GenerateVendedSecretName(Oid serverOid,
												  const char *secretId);

#endif

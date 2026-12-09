/*
 * Copyright 2026 Snowflake Inc.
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
 * REST catalog HTTP transport.
 *
 * SendRequestToRestCatalog wraps SendHttpRequest with REST-catalog-
 * specific retry classification: 429 (short backoff), 503 (long
 * backoff), and 419 or a first 401 (force-refresh the credential via the
 * auth layer and patch the Authorization header before retrying).
 *
 * ReportHTTPError translates a failed HttpResult into a Postgres ereport
 * that names the failed operation, parsing the standard REST-catalog
 * error envelope:
 *
 *     { "error": { "message": ..., "type": ..., "code": ... } }
 *
 * JsonbGetStringByPath is the JSONB navigator used here, in the auth
 * layer, and in the REST API ops to extract leaf string values from
 * REST response bodies.
 */

#include "postgres.h"

#include "pg_extension_base/pg_compat.h"

#include "fmgr.h"
#include "lib/stringinfo.h"
#include "nodes/miscnodes.h"
#include "portability/instr_time.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/numeric.h"

#include "pg_extension_base/base_workers.h"
#include "pg_lake/http/http_client.h"
#include "pg_lake/iceberg/catalog_log.h"
#include "pg_lake/iceberg/catalog_stats.h"
#include "pg_lake/rest_catalog/rest_catalog.h"

/* error bodies are small; anything larger or deeper is not worth parsing */
#define MAX_ERROR_BODY_LENGTH (64 * 1024)
#define MAX_ERROR_BODY_DEPTH 32


/*
 * Retry actions returned by ClassifyRestCatalogRequestRetry.
 */
typedef enum RestCatalogRequestRetryAction
{
	REST_CATALOG_RETRY_STOP,
	REST_CATALOG_RETRY_BACKOFF_SHORT,	/* 429 Too Many Requests */
	REST_CATALOG_RETRY_BACKOFF_LONG,	/* 503 Service Unavailable */
	REST_CATALOG_RETRY_REFRESH_AUTH /* 419 Token Expired, or a first 401 */
}			RestCatalogRequestRetryAction;


/*
 * UpdateAuthorizationHeader finds the "Authorization: ..." entry in the header
 * list and replaces it with a new one carrying the given value.  The value
 * includes its own scheme, since a credential provider may authenticate with
 * something other than a bearer token.  If no matching header is found the
 * function is a no-op (defensive).
 */
static void
UpdateAuthorizationHeader(List *headers, const char *authorization)
{
	const char *prefix = "Authorization: ";
	ListCell   *lc;

	foreach(lc, headers)
	{
		char	   *header = (char *) lfirst(lc);

		if (strncmp(header, prefix, strlen(prefix)) == 0)
		{
			lfirst(lc) = psprintf("Authorization: %s", authorization);
			return;
		}
	}
}


/*
 * ClassifyRestCatalogRequestRetry decides whether to retry and, if so, what
 * kind of action the caller should take.
 *
 * authRefreshable is false for the credential request itself, which has no
 * credential to refresh.  authAlreadyRefreshed records whether this request
 * has spent its one 401 refresh.
 */
static RestCatalogRequestRetryAction
ClassifyRestCatalogRequestRetry(long status, int maxRetry, int retryNo,
								bool authRefreshable, bool authAlreadyRefreshed,
								bool idempotent)
{
	if (retryNo > maxRetry)
		return REST_CATALOG_RETRY_STOP;

	/* too many requests, wait some time */
	if (status == HTTP_STATUS_TOO_MANY_REQUESTS)
		return REST_CATALOG_RETRY_BACKOFF_SHORT;

	/*
	 * server unavailable, let's wait a bit more, unless the request may have
	 * been applied behind a gateway that answered 503
	 */
	if (status == HTTP_STATUS_SERVICE_UNAVAILABLE && idempotent)
		return REST_CATALOG_RETRY_BACKOFF_LONG;

	/* token expired, retry after refreshing token */
	if (status == HTTP_STATUS_TOKEN_EXPIRED && authRefreshable)
		return REST_CATALOG_RETRY_REFRESH_AUTH;

	/*
	 * 401 does not say whether the credential lapsed or was never authorized
	 * in the first place, so it earns a single refresh: enough to recover
	 * from one that expired between minting and use, while a genuine
	 * authorization failure still surfaces on the next response rather than
	 * consuming every retry slot.  Catalogs behind an OAuth2 token exchange
	 * answer 401 here, where Polaris answers the non-standard 419.
	 */
	if (status == HTTP_STATUS_UNAUTHORIZED && authRefreshable && !authAlreadyRefreshed)
		return REST_CATALOG_RETRY_REFRESH_AUTH;

	return REST_CATALOG_RETRY_STOP;
}


/*
 * SendRestCatalogRequest sends an HTTP request to the rest catalog
 * with retry logic for retriable errors, attempting up to
 * MAX_HTTP_RETRY_FOR_REST_CATALOG times.
 *
 * LightSleep reacts to signals, and can easily throw an error (e.g.,
 * cancel backend). This function can be called at post-commit hook,
 * so normally we wouldn't want any errors to happen, but then
 * Postgres already prevents post-commit backends to receive signals.
 *
 * canRefreshCredential is false only for the credential request itself
 * (see SendCredentialRequestToRestCatalog), both to avoid recursion and so
 * that its own 401 is reported as the authentication failure it is.
 *
 * A failure is logged under op once retries are over; logging must not
 * throw, for the same post-commit reason.
 */
static HttpResult
SendRestCatalogRequest(RestCatalogOptions * opts, RestCatalogOp op,
					   bool canRefreshCredential, bool idempotent, HttpMethod method,
					   const char *url, const char *body, List *headers)
{
	const int	MAX_HTTP_RETRY_FOR_REST_CATALOG = 3;

	bool		authAlreadyRefreshed = false;

	/*
	 * Only the built-in catalog, reached through the deployment's own edge,
	 * is addressed by the certificate that edge issued.  A third-party
	 * catalog gets an ordinary TLS handshake, so it neither sees an identity
	 * that means nothing to it nor has to be verified against a private
	 * authority. Resolution already refuses horizon on a user-created server;
	 * gating on isBuiltin here keeps the deployment certificate off any
	 * endpoint a server owner chose even if that ever changes.
	 */
	HttpTlsClientAuth clientAuth =
		(opts->isBuiltin && opts->authType == REST_CATALOG_AUTH_TYPE_HORIZON) ?
		HTTP_TLS_DEPLOYMENT_CLIENT_CERT : HTTP_TLS_NO_CLIENT_CERT;

	HttpResult	result;
	bool		done = false;
	CatalogRetryReason retryReason = CATALOG_RETRY_RATE_LIMITED;
	instr_time	startTime;
	instr_time	elapsed;

	INSTR_TIME_SET_CURRENT(startTime);

	for (int retryNo = 1; retryNo <= MAX_HTTP_RETRY_FOR_REST_CATALOG && !done; retryNo++)
	{
		if (retryNo > 1)
			CountCatalogRetry(opts, op, retryReason);

		result = SendHttpRequest(method, url, body, headers, clientAuth);

		switch (ClassifyRestCatalogRequestRetry(result.status, MAX_HTTP_RETRY_FOR_REST_CATALOG,
												retryNo, canRefreshCredential, authAlreadyRefreshed,
												idempotent))
		{
			case REST_CATALOG_RETRY_BACKOFF_SHORT:
				retryReason = CATALOG_RETRY_RATE_LIMITED;
				LightSleep(LinearBackoffSleepMs(500, retryNo));
				continue;

			case REST_CATALOG_RETRY_BACKOFF_LONG:
				retryReason = CATALOG_RETRY_UNAVAILABLE;
				LightSleep(LinearBackoffSleepMs(5000, retryNo));
				continue;

			case REST_CATALOG_RETRY_REFRESH_AUTH:
				{
					/*
					 * Force-refresh the cached credential and update the
					 * Authorization header so the retried request carries the
					 * new one.
					 */
					bool		forceRefreshToken = true;
					char	   *fresh = GetRestCatalogAuthorization(opts, forceRefreshToken);

					UpdateAuthorizationHeader(headers, fresh);
					authAlreadyRefreshed = true;
					retryReason = CATALOG_RETRY_AUTH_REFRESH;
					continue;
				}

			case REST_CATALOG_RETRY_STOP:
				done = true;
				break;
		}
	}

	INSTR_TIME_SET_CURRENT(elapsed);
	INSTR_TIME_SUBTRACT(elapsed, startTime);

	LogCatalogRequest(opts, op, &result);
	CountCatalogRequest(opts, op, &result, INSTR_TIME_GET_MICROSEC(elapsed));

	return result;
}


/*
 * SendRequestToRestCatalog sends a request carrying the catalog's current
 * credential, which it will refresh and retry with once if the catalog
 * rejects it as expired.
 *
 * A NONE-auth catalog carries no credential to refresh -- refresh would
 * dead-end in FetchOAuth2AccessToken's missing-credential error instead of
 * surfacing whatever actually caused the 401, so canRefreshCredential is
 * forced false for it, same as the credential request itself below.
 */
HttpResult
SendRequestToRestCatalog(RestCatalogOptions * opts, RestCatalogOp op,
						 HttpMethod method, const char *url,
						 const char *body, List *headers)
{
	bool		canRefreshCredential = (opts->authType != REST_CATALOG_AUTH_TYPE_NONE);

	bool		idempotent = true;

	return SendRestCatalogRequest(opts, op, canRefreshCredential, idempotent,
								  method, url, body, headers);
}


/*
 * SendNonIdempotentRequestToRestCatalog is SendRequestToRestCatalog for a
 * request that the catalog may have applied when it answers 503, such as a
 * commit, which is therefore not retried on 503.
 */
HttpResult
SendNonIdempotentRequestToRestCatalog(RestCatalogOptions * opts, RestCatalogOp op,
									  HttpMethod method, const char *url,
									  const char *body, List *headers)
{
	bool		canRefreshCredential = (opts->authType != REST_CATALOG_AUTH_TYPE_NONE);
	bool		idempotent = false;

	return SendRestCatalogRequest(opts, op, canRefreshCredential, idempotent,
								  method, url, body, headers);
}


/*
 * SendCredentialRequestToRestCatalog sends the request that obtains the
 * credential the requests above carry.
 */
HttpResult
SendCredentialRequestToRestCatalog(RestCatalogOptions * opts, const char *url,
								   const char *body, List *headers)
{
	bool		canRefreshCredential = false;

	bool		idempotent = true;

	return SendRestCatalogRequest(opts, REST_CATALOG_OP_TOKEN, canRefreshCredential,
								  idempotent, HTTP_POST, url, body, headers);
}


/*
 * IsParseableErrorBody returns whether an error body is short and shallow
 * enough that jsonb_in cannot raise a hard error on it.  It counts nesting
 * outside of strings, so it cannot raise either.
 */
static bool
IsParseableErrorBody(const char *body)
{
	int			depth = 0;
	bool		inString = false;
	size_t		length = 0;

	for (const char *cursor = body; *cursor != '\0'; cursor++)
	{
		if (++length > MAX_ERROR_BODY_LENGTH)
			return false;

		if (inString)
		{
			if (*cursor == '\\' && cursor[1] != '\0')
				cursor++;
			else if (*cursor == '"')
				inString = false;
		}
		else if (*cursor == '"')
			inString = true;
		else if (*cursor == '{' || *cursor == '[')
		{
			if (++depth > MAX_ERROR_BODY_DEPTH)
				return false;
		}
		else if (*cursor == '}' || *cursor == ']')
			depth--;
	}

	return true;
}


/*
 * GetRestCatalogErrorFields sets the error message and type from a REST
 * catalog error response, or leaves them NULL.  The type is the Iceberg
 * error envelope's, or the error code of an OAuth2 error response, which has
 * no message.
 *
 * ReportHTTPError and the catalog error log also run after commit, where any
 * ERROR becomes a PANIC, and the body can be anything a catalog or a proxy
 * in front of it sent.  So parse it without raising errors and skip what
 * does not fit.  A soft parse still raises on deep nesting
 * (check_stack_depth) and on oversized jsonb, so bodies that could hit
 * either are skipped before parsing.
 */
void
GetRestCatalogErrorFields(const char *body, const char **message, const char **type)
{
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	Datum		jsonbDatum;

	if (body == NULL || !IsParseableErrorBody(body) ||
		!DirectInputFunctionCallSafe(jsonb_in, (char *) body, InvalidOid, -1,
									 (Node *) &escontext, &jsonbDatum))
		return;

	Jsonb	   *jsonb = DatumGetJsonbP(jsonbDatum);

	if (!JsonContainerIsObject(&jsonb->root))
		return;

	JsonbValue *error = getKeyJsonValueFromContainer(&jsonb->root, "error", strlen("error"), NULL);

	if (error != NULL && error->type == jbvString)
	{
		*type = pnstrdup(error->val.string.val, error->val.string.len);
		return;
	}

	if (error == NULL || error->type != jbvBinary ||
		!JsonContainerIsObject(error->val.binary.data))
		return;

	JsonbValue *messageValue = getKeyJsonValueFromContainer(error->val.binary.data, "message",
															strlen("message"), NULL);
	JsonbValue *typeValue = getKeyJsonValueFromContainer(error->val.binary.data, "type",
														 strlen("type"), NULL);

	if (messageValue != NULL && messageValue->type == jbvString)
		*message = pnstrdup(messageValue->val.string.val, messageValue->val.string.len);

	if (typeValue != NULL && typeValue->type == jbvString)
		*type = pnstrdup(typeValue->val.string.val, typeValue->val.string.len);
}


/*
 * RestCatalogRequestFailure describes the request that failed, naming the
 * catalog object it was for.
 */
static char *
RestCatalogRequestFailure(RestCatalogOp op, const char *catalogName,
						  const char *namespaceName, const char *tableName)
{
	StringInfoData object;

	initStringInfo(&object);
	appendStringInfoString(&object, catalogName);
	if (namespaceName != NULL)
		appendStringInfo(&object, ".%s", namespaceName);
	if (tableName != NULL)
		appendStringInfo(&object, ".%s", tableName);

	switch (op)
	{
		case REST_CATALOG_OP_LIST_NAMESPACES:
			return psprintf("could not list the namespaces of catalog \"%s\" in the REST catalog",
							object.data);

		case REST_CATALOG_OP_GET_NAMESPACE:
			return psprintf("could not look up namespace \"%s\" in the REST catalog",
							object.data);

		case REST_CATALOG_OP_CREATE_NAMESPACE:
			return psprintf("could not create namespace \"%s\" in the REST catalog",
							object.data);

		case REST_CATALOG_OP_LOAD_TABLE:
			return psprintf("could not load table \"%s\" from the REST catalog",
							object.data);

		case REST_CATALOG_OP_CREATE_TABLE:
		case REST_CATALOG_OP_PUBLISH_CREATE_TABLE:
			return psprintf("could not create table \"%s\" in the REST catalog",
							object.data);

		case REST_CATALOG_OP_PUBLISH_DROP_TABLE:
			return psprintf("could not drop table \"%s\" from the REST catalog",
							object.data);

		case REST_CATALOG_OP_PUBLISH_COMMIT:
			return psprintf("could not commit changes to catalog \"%s\" in the REST catalog",
							object.data);

		default:
			return pstrdup("REST catalog request failed");
	}
}


/*
 * RestCatalogErrorCode picks the SQLSTATE for a failed REST catalog
 * response, so clients can tell a missing grant or a missing object from
 * other failures without parsing the message.
 */
static int
RestCatalogErrorCode(long status, const char *type)
{
	if (status == HTTP_STATUS_FORBIDDEN)
		return ERRCODE_INSUFFICIENT_PRIVILEGE;

	if (status == HTTP_STATUS_NOT_FOUND && type != NULL)
	{
		if (strcmp(type, "NoSuchTableException") == 0)
			return ERRCODE_UNDEFINED_TABLE;
		if (strcmp(type, "NoSuchNamespaceException") == 0)
			return ERRCODE_UNDEFINED_SCHEMA;
	}

	return ERRCODE_EXTERNAL_ROUTINE_EXCEPTION;
}


/*
 * ReportHTTPError reports a failed REST catalog request.  The primary
 * message names the operation and the catalog object, followed by the
 * message from the catalog's error response:
 *
 * {
 *  "error": {
 *    "message": "Malformed request",
 *    "type": "BadRequestException",
 *    "code": 400
 *  }
 * }
 *
 * namespaceName and tableName are NULL for a request that is not about one.
 */
void
ReportHTTPError(HttpResult httpResult, int level, RestCatalogOp op,
				const char *catalogName, const char *namespaceName,
				const char *tableName)
{
	char	   *failure = RestCatalogRequestFailure(op, catalogName, namespaceName,
													tableName);

	/*
	 * This is a curl error, so we don't have a proper HttpResult, don't even
	 * try to parse the response.
	 */
	if (httpResult.status == 0)
	{
		ereport(level,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("%s: %s", failure,
						httpResult.errorMsg ? httpResult.errorMsg : "unknown error")));

		return;
	}

	const char *message = NULL;
	const char *type = NULL;

	GetRestCatalogErrorFields(httpResult.body, &message, &type);

	ereport(level,
			(errcode(RestCatalogErrorCode(httpResult.status, type)),
			 message ? errmsg("%s: %s", failure, message) : errmsg("%s", failure),
			 type ? errdetail("The REST catalog returned HTTP %ld (%s).",
							  httpResult.status, type) :
			 errdetail("The REST catalog returned HTTP %ld.", httpResult.status)));
}


/*
 * Get a string value at the given JSON path: key1 -> key2 -> ... -> keyN
 * - jsonb_text: input JSON text (e.g., from an HTTP response)
 * - nkeys: number of keys in the path
 * - ...: const char* keys, in order
 *
 * On success: returns palloc'd C-string in the current memory context.
 * On failure: ERROR (missing key, non-object mid-level, non-string leaf).
 */
char *
JsonbGetStringByPath(const char *jsonb_text, int nkeys,...)
{
	if (nkeys <= 0)
		ereport(ERROR, (errmsg("invalid jsonb path: number of keys must be > 0")));

	Datum		jsonbDatum = DirectFunctionCall1(jsonb_in, CStringGetDatum(jsonb_text));
	Jsonb	   *jb = DatumGetJsonbP(jsonbDatum);

	JsonbContainer *container = &jb->root;

	va_list		variableArgList;

	va_start(variableArgList, nkeys);

	for (int argIndex = 0; argIndex < nkeys; argIndex++)
	{
		const char *key = va_arg(variableArgList, const char *);
		JsonbValue	keyVal;
		JsonbValue *val;

		if (!JsonContainerIsObject(container))
			ereport(ERROR, (errmsg("json path step %d: not an object", argIndex + 1)));

		keyVal.type = jbvString;
		keyVal.val.string.val = (char *) key;
		keyVal.val.string.len = strlen(key);

		val = findJsonbValueFromContainer(container, JB_FOBJECT, &keyVal);
		if (val == NULL)
			return NULL;

		if (argIndex < nkeys - 1)
		{
			if (val->type != jbvBinary || !JsonContainerIsObject(val->val.binary.data))
				ereport(ERROR, (errmsg("json path step %d: key \"%s\" is not an object", argIndex + 1, key)));

			container = val->val.binary.data;	/* descend */
		}
		else
		{
			if (!(val->type == jbvString || val->type == jbvNumeric))
				ereport(ERROR, (errmsg("leaf \"%s\" is not a string or numeric", key)));

			va_end(variableArgList);

			if (val->type == jbvString)
				return pnstrdup(val->val.string.val, val->val.string.len);
			else
			{
				bool		haveError = false;

				int			valInt = numeric_int4_opt_error(val->val.numeric,
															&haveError);

				if (haveError)
				{
					ereport(ERROR, (errmsg("integer out of range")));
				}

				return psprintf("%d", valInt);
			}
		}
	}

	va_end(variableArgList);
	ereport(ERROR, (errmsg("unexpected json path handling error")));
}


/*
 * StringByPathFromContainer walks nkeys object keys from container and
 * returns the string it arrives at, or NULL if any step is missing or
 * is not of the expected shape.  The caller owns ap.
 */
static char *
StringByPathFromContainer(JsonbContainer *container, int nkeys, va_list ap)
{
	for (int i = 0; i < nkeys; i++)
	{
		const char *key = va_arg(ap, const char *);
		JsonbValue	keyVal;
		JsonbValue *val;

		if (!JsonContainerIsObject(container))
			return NULL;

		keyVal.type = jbvString;
		keyVal.val.string.val = (char *) key;
		keyVal.val.string.len = strlen(key);

		val = findJsonbValueFromContainer(container, JB_FOBJECT, &keyVal);
		if (val == NULL)
			return NULL;

		if (i < nkeys - 1)
		{
			if (val->type != jbvBinary ||
				!JsonContainerIsObject(val->val.binary.data))
				return NULL;

			container = val->val.binary.data;
		}
		else if (val->type == jbvString)
			return pnstrdup(val->val.string.val, val->val.string.len);
	}

	return NULL;
}


/*
 * JsonbGetOptionalStringByPath works like JsonbGetStringByPath, but
 * returns NULL instead of raising an ERROR when a key is missing or
 * a mid-level value is not an object.
 */
char *
JsonbGetOptionalStringByPath(const char *jsonb_text, int nkeys,...)
{
	if (nkeys <= 0 || jsonb_text == NULL || *jsonb_text == '\0')
		return NULL;

	Datum		jsonbDatum = DirectFunctionCall1(jsonb_in,
												 CStringGetDatum(jsonb_text));
	Jsonb	   *jb = DatumGetJsonbP(jsonbDatum);
	va_list		ap;
	char	   *result;

	va_start(ap, nkeys);
	result = StringByPathFromContainer(&jb->root, nkeys, ap);
	va_end(ap);

	return result;
}


/*
 * JsonbGetOptionalString is JsonbGetOptionalStringByPath over an
 * already-parsed document, for callers that read several fields out of
 * one response and should not pay to parse it again for each of them.
 */
char *
JsonbGetOptionalString(Jsonb *jb, int nkeys,...)
{
	if (nkeys <= 0 || jb == NULL)
		return NULL;

	va_list		ap;
	char	   *result;

	va_start(ap, nkeys);
	result = StringByPathFromContainer(&jb->root, nkeys, ap);
	va_end(ap);

	return result;
}


/*
 * JsonbGetObject returns the nested object stored under a top-level key
 * as a document of its own, or NULL when the key is absent or does not
 * hold an object.
 */
Jsonb *
JsonbGetObject(Jsonb *jb, const char *key)
{
	if (jb == NULL)
		return NULL;

	JsonbContainer *root = &jb->root;

	if (!JsonContainerIsObject(root))
		return NULL;

	JsonbValue	keyVal;

	keyVal.type = jbvString;
	keyVal.val.string.val = (char *) key;
	keyVal.val.string.len = strlen(key);

	JsonbValue *val = findJsonbValueFromContainer(root, JB_FOBJECT, &keyVal);

	if (val == NULL || val->type != jbvBinary ||
		!JsonContainerIsObject(val->val.binary.data))
		return NULL;

	return JsonbValueToJsonb(val);
}


/*
 * JsonbObjectKeys returns an object's own keys as palloc'd strings.  When
 * mapKey is NULL the object is jb itself; otherwise it is the object
 * stored under jb->mapKey.  Returns NIL when there is no such object.
 */
List *
JsonbObjectKeys(Jsonb *jb, const char *mapKey)
{
	if (jb == NULL)
		return NIL;

	Jsonb	   *object = mapKey == NULL ? jb : JsonbGetObject(jb, mapKey);

	if (object == NULL || !JsonContainerIsObject(&object->root))
		return NIL;

	List	   *keys = NIL;
	JsonbIterator *it = JsonbIteratorInit(&object->root);
	JsonbValue	value;
	JsonbIteratorToken token;

	/* skipNested confines this to the object's own keys */
	while ((token = JsonbIteratorNext(&it, &value, true)) != WJB_DONE)
	{
		if (token == WJB_KEY && value.type == jbvString)
			keys = lappend(keys, pnstrdup(value.val.string.val,
										  value.val.string.len));
	}

	return keys;
}


/*
 * JsonbGetArrayElementObjects navigates a top-level object key
 * `arrayKey` that holds a JSON array and returns one JsonbArrayElement
 * per array element, in order.  Each element's `objectKey` nested
 * object is returned as a document of its own, along with the
 * element's `elementStringKey` string field.  Elements that are not
 * objects, or that carry no such nested object, are skipped.  Returns
 * NIL when the array is absent or yields nothing usable.
 *
 * This parses the Iceberg REST `storage-credentials` array, whose
 * elements look like { "prefix": "s3://...", "config": { ... } }.  A
 * catalog may vend several, for instance one credential for the data
 * files and another for the metadata directory.
 */
List *
JsonbGetArrayElementObjects(Jsonb *jb, const char *arrayKey,
							const char *objectKey, const char *elementStringKey)
{
	List	   *elements = NIL;

	if (jb == NULL)
		return NIL;

	JsonbContainer *root = &jb->root;

	if (!JsonContainerIsObject(root))
		return NIL;

	JsonbValue	keyVal;

	keyVal.type = jbvString;
	keyVal.val.string.val = (char *) arrayKey;
	keyVal.val.string.len = strlen(arrayKey);

	JsonbValue *arrVal = findJsonbValueFromContainer(root, JB_FOBJECT, &keyVal);

	if (arrVal == NULL || arrVal->type != jbvBinary ||
		!JsonContainerIsArray(arrVal->val.binary.data))
		return NIL;

	JsonbContainer *arrContainer = arrVal->val.binary.data;
	uint32		elementCount = JsonContainerSize(arrContainer);

	for (uint32 i = 0; i < elementCount; i++)
	{
		JsonbValue *elem = getIthJsonbValueFromContainer(arrContainer, i);

		if (elem == NULL || elem->type != jbvBinary ||
			!JsonContainerIsObject(elem->val.binary.data))
			continue;

		JsonbContainer *elemContainer = elem->val.binary.data;
		JsonbValue	oKey;

		oKey.type = jbvString;
		oKey.val.string.val = (char *) objectKey;
		oKey.val.string.len = strlen(objectKey);

		JsonbValue *oVal = findJsonbValueFromContainer(elemContainer, JB_FOBJECT, &oKey);

		if (oVal == NULL || oVal->type != jbvBinary ||
			!JsonContainerIsObject(oVal->val.binary.data))
			continue;

		JsonbArrayElement *element = palloc0(sizeof(JsonbArrayElement));

		element->object = JsonbValueToJsonb(oVal);

		if (elementStringKey != NULL)
		{
			JsonbValue	sKey;

			sKey.type = jbvString;
			sKey.val.string.val = (char *) elementStringKey;
			sKey.val.string.len = strlen(elementStringKey);

			JsonbValue *sVal = findJsonbValueFromContainer(elemContainer,
														   JB_FOBJECT, &sKey);

			if (sVal != NULL && sVal->type == jbvString)
				element->stringValue = pnstrdup(sVal->val.string.val,
												sVal->val.string.len);
		}

		elements = lappend(elements, element);
	}

	return elements;
}

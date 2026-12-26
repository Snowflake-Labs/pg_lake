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

#define DUCKDB_EXTENSION_MAIN

#include "duckdb.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/capi/capi_internal.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/default/default_schemas.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/cast_helpers.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/common/types/geometry_crs.hpp"

#include "httpfs.hpp"
#include "s3fs.hpp"
#include "hffs.hpp"
#include "azure_blob_filesystem.hpp"
#include "azure_dfs_filesystem.hpp"
#include "azure_extension.hpp"
#include "postgres_scanner_extension.hpp"

#include "duckdb_pglake_extension.hpp"
#include "pg_lake/fs/pg_lake_s3fs.hpp"
#include "pg_lake/fs/file_cache_manager.hpp"
#include "pg_lake/fs/functions.hpp"
#include "pg_lake/fs/caching_file_system.hpp"
#include "pg_lake/fs/httpfs_extended.hpp"
#include "pg_lake/fs/region_aware_s3fs.hpp"
#include "pg_lake/query_listener.hpp"
#include "pg_lake/utility_functions.hpp"

/* whether to show DEBUG logs */
bool PgLakePgcompatIsOutputVerbose = false;

// new explicit entrypoints
extern "C" void postgres_scanner_duckdb_cpp_init(duckdb::ExtensionLoader &loader);


namespace duckdb {

inline void ToDateScalarFun(DataChunk &args, ExpressionState &state, Vector &result) {
    auto &name_vector = args.data[0];
    UnaryExecutor::Execute<double, date_t>(
	    name_vector, result, args.size(),
	    [&](double daysSinceEpoch) {
			return date_t((int32_t) daysSinceEpoch);
        });
}

inline void ThrowInternalError(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &str = duckdb::StringValue::Get(args.GetValue(0,0));
	throw InternalException(str);
}


inline void AcoshPG(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input_vector = args.data[0];

	UnaryExecutor::Execute<double, double>(
		input_vector, result, args.size(),
		[&](double value) {
			if (value < 1.0) {
				throw InvalidInputException("input is out of range");
			}
			return std::acosh(value);
		});
}


inline void AtanhPG(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input_vector = args.data[0];

	UnaryExecutor::Execute<double, double>(
		input_vector, result, args.size(),
		[&](double value) {
			if (value < -1.0 || value > 1.0) {
				throw InvalidInputException("input is out of range");
			}
			return std::atanh(value);
		});
}


/*
 * InitcapPG implements the Postgres initcap(text) function for the
 * C collation.
 *
 * This mimics Postgres's asc_initcap(): pure ASCII, byte-at-a-time
 */
inline void InitcapPG(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input_vector = args.data[0];

	UnaryExecutor::Execute<string_t, string_t>(
		input_vector, result, args.size(),
		[&](string_t input) {
			auto input_data = input.GetData();
			auto input_size = input.GetSize();

			auto result_str = StringVector::EmptyString(result, input_size);
			auto result_data = result_str.GetDataWriteable();

			bool wasalnum = false;
			for (idx_t i = 0; i < input_size; i++) {
				unsigned char c = input_data[i];

				if (wasalnum)
					c = tolower(c);
				else
					c = toupper(c);

				result_data[i] = c;
				wasalnum = ((c >= 'A' && c <= 'Z') ||
							(c >= 'a' && c <= 'z') ||
							(c >= '0' && c <= '9'));
			}

			result_str.Finalize();
			return result_str;
		});
}


/*
 * Implement PostgreSQL upper() and lower() for C ctype collations.
 * Only ASCII letters change case; non-ASCII bytes are preserved.
 */
template <bool TO_UPPER>
inline void AsciiCasePG(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input_vector = args.data[0];

	UnaryExecutor::Execute<string_t, string_t>(
		input_vector, result, args.size(),
		[&](string_t input) {
			auto input_data = input.GetData();
			auto input_size = input.GetSize();

			auto result_str = StringVector::EmptyString(result, input_size);
			auto result_data = result_str.GetDataWriteable();

			for (idx_t i = 0; i < input_size; i++) {
				unsigned char c = input_data[i];

				if (TO_UPPER && c >= 'a' && c <= 'z')
					c -= 'a' - 'A';
				else if (!TO_UPPER && c >= 'A' && c <= 'Z')
					c += 'a' - 'A';

				result_data[i] = c;
			}

			result_str.Finalize();
			return result_str;
		});
}


static const char PgBase64Chars[] =
	"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

static const int8_t PgBase64Lookup[128] = {
	-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, 62, -1, -1, -1, 63,
	52, 53, 54, 55, 56, 57, 58, 59, 60, 61, -1, -1, -1, -1, -1, -1,
	-1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14,
	15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, -1, -1, -1, -1, -1,
	-1, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40,
	41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, -1, -1, -1, -1, -1,
};

static const int8_t PgHexLookup[128] = {
	-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
	0, 1, 2, 3, 4, 5, 6, 7, 8, 9, -1, -1, -1, -1, -1, -1,
	-1, 10, 11, 12, 13, 14, 15, -1, -1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
	-1, 10, 11, 12, 13, 14, 15, -1, -1, -1, -1, -1, -1, -1, -1, -1,
	-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
};

static inline bool IsPgDecodeWhitespace(char c)
{
	return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

/* PgBase64Value returns the 6 bits c stands for, or -1 if it is no base64 character */
static inline int PgBase64Value(char c)
{
	unsigned char u = (unsigned char) c;

	return u < 128 ? PgBase64Lookup[u] : -1;
}

/*
 * PgCharLength returns the length of the UTF-8 character at s, which error
 * messages quote whole, as Postgres's pg_mblen() does.
 */
static inline idx_t PgCharLength(const char *s, const char *end)
{
	unsigned char c = (unsigned char) *s;
	idx_t len = 1;

	if ((c & 0xE0) == 0xC0)
		len = 2;
	else if ((c & 0xF0) == 0xE0)
		len = 3;
	else if ((c & 0xF8) == 0xF0)
		len = 4;

	return MinValue<idx_t>(len, end - s);
}

/*
 * Base64EncodePG implements Postgres's encode(bytea, 'base64'), a port of
 * pg_base64_encode(): a line break follows every 76 characters of full
 * groups, the last full group included, but not the padded group that ends
 * the text when the input length is not a multiple of 3.
 */
inline void Base64EncodePG(DataChunk &args, ExpressionState &state, Vector &result)
{
	UnaryExecutor::Execute<string_t, string_t>(
		args.data[0], result, args.size(),
		[&](string_t input) {
			auto src = reinterpret_cast<const unsigned char *>(input.GetData());
			idx_t len = input.GetSize();
			idx_t full_groups = len / 3;
			idx_t encoded_len = (len + 2) / 3 * 4 + full_groups / 19;

			auto encoded = StringVector::EmptyString(result, encoded_len);
			char *dst = encoded.GetDataWriteable();
			char *p = dst;

			for (idx_t group_index = 0; group_index < full_groups; group_index++) {
				const unsigned char *g = src + group_index * 3;
				uint32_t group = ((uint32_t) g[0] << 16) | ((uint32_t) g[1] << 8) | g[2];

				*p++ = PgBase64Chars[(group >> 18) & 0x3f];
				*p++ = PgBase64Chars[(group >> 12) & 0x3f];
				*p++ = PgBase64Chars[(group >> 6) & 0x3f];
				*p++ = PgBase64Chars[group & 0x3f];

				/* 19 groups make a line of 76 characters */
				if (group_index % 19 == 18)
					*p++ = '\n';
			}

			idx_t rest = len - full_groups * 3;

			if (rest > 0) {
				const unsigned char *g = src + full_groups * 3;
				uint32_t group = ((uint32_t) g[0] << 16) | (rest == 2 ? (uint32_t) g[1] << 8 : 0);

				*p++ = PgBase64Chars[(group >> 18) & 0x3f];
				*p++ = PgBase64Chars[(group >> 12) & 0x3f];
				*p++ = (rest == 2) ? PgBase64Chars[(group >> 6) & 0x3f] : '=';
				*p++ = '=';
			}

			D_ASSERT(idx_t(p - dst) == encoded_len);
			encoded.Finalize();
			return encoded;
		});
}

/*
 * Base64DecodePG implements Postgres's decode(text, 'base64'), a port of
 * pg_base64_decode(): spaces, tabs and line breaks are skipped, and invalid
 * input fails with Postgres's messages.
 */
inline void Base64DecodePG(DataChunk &args, ExpressionState &state, Vector &result)
{
	std::vector<char> decoded;

	UnaryExecutor::Execute<string_t, string_t>(
		args.data[0], result, args.size(),
		[&](string_t input) {
			const char *s = input.GetData();
			const char *srcend = s + input.GetSize();
			int pos = 0;
			int end = 0;
			uint32_t buf = 0;

			if (decoded.size() < input.GetSize() / 4 * 3 + 3)
				decoded.resize(input.GetSize() / 4 * 3 + 3);

			char *dst = decoded.data();
			char *p = dst;

			while (s < srcend) {
				/* whole groups of base64 characters, until whitespace or padding */
				if (pos == 0 && end == 0 && srcend - s >= 4) {
					int b0 = PgBase64Value(s[0]);
					int b1 = PgBase64Value(s[1]);
					int b2 = PgBase64Value(s[2]);
					int b3 = PgBase64Value(s[3]);

					if ((b0 | b1 | b2 | b3) >= 0) {
						uint32_t group = (b0 << 18) | (b1 << 12) | (b2 << 6) | b3;

						*p++ = (char) ((group >> 16) & 255);
						*p++ = (char) ((group >> 8) & 255);
						*p++ = (char) (group & 255);
						s += 4;
						continue;
					}
				}

				char c = *s++;
				int b;

				if (IsPgDecodeWhitespace(c))
					continue;

				if (c == '=') {
					if (!end) {
						if (pos == 2)
							end = 1;
						else if (pos == 3)
							end = 2;
						else
							throw InvalidInputException("unexpected \"=\" while decoding base64 sequence");
					}
					b = 0;
				} else {
					b = PgBase64Value(c);
					if (b < 0)
						throw InvalidInputException(
							"invalid symbol \"%s\" found while decoding base64 sequence",
							std::string(s - 1, PgCharLength(s - 1, srcend)));
				}

				buf = (buf << 6) + b;
				pos++;
				if (pos == 4) {
					*p++ = (char) ((buf >> 16) & 255);
					if (end == 0 || end > 1)
						*p++ = (char) ((buf >> 8) & 255);
					if (end == 0 || end > 2)
						*p++ = (char) (buf & 255);
					buf = 0;
					pos = 0;
				}
			}

			if (pos != 0)
				throw InvalidInputException("invalid base64 end sequence");

			return StringVector::AddStringOrBlob(result, dst, p - dst);
		});
}

/*
 * HexDecodePG implements Postgres's decode(text, 'hex'), a port of
 * hex_decode_safe(): spaces, tabs and line breaks between pairs of digits
 * are skipped, and invalid input fails with Postgres's messages.
 */
inline void HexDecodePG(DataChunk &args, ExpressionState &state, Vector &result)
{
	std::vector<char> decoded;

	UnaryExecutor::Execute<string_t, string_t>(
		args.data[0], result, args.size(),
		[&](string_t input) {
			const char *s = input.GetData();
			const char *srcend = s + input.GetSize();

			if (decoded.size() < input.GetSize() / 2 + 1)
				decoded.resize(input.GetSize() / 2 + 1);

			char *dst = decoded.data();
			char *p = dst;

			while (s < srcend) {
				if (IsPgDecodeWhitespace(*s)) {
					s++;
					continue;
				}

				unsigned char c1 = (unsigned char) *s;
				int v1 = c1 < 127 ? PgHexLookup[c1] : -1;

				if (v1 < 0)
					throw InvalidInputException("invalid hexadecimal digit: \"%s\"",
												std::string(s, PgCharLength(s, srcend)));
				s++;
				if (s >= srcend)
					throw InvalidInputException("invalid hexadecimal data: odd number of digits");

				unsigned char c2 = (unsigned char) *s;
				int v2 = c2 < 127 ? PgHexLookup[c2] : -1;

				if (v2 < 0)
					throw InvalidInputException("invalid hexadecimal digit: \"%s\"",
												std::string(s, PgCharLength(s, srcend)));
				s++;
				*p++ = (char) ((v1 << 4) | v2);
			}

			return StringVector::AddStringOrBlob(result, dst, p - dst);
		});
}


/*
 * GetRawUuidUpper returns the first 8 bytes of a UUID as a big-endian
 * integer.  DuckDB stores UUIDs as hugeint with the most significant bit
 * flipped to preserve sort order, so flip it back.
 */
static inline uint64_t GetRawUuidUpper(hugeint_t value)
{
	return static_cast<uint64_t>(value.upper) ^ (uint64_t(1) << 63);
}


/*
 * IsRfc9562Variant reports whether the UUID has the RFC 9562 variant, which
 * Postgres requires before extracting any field.  The variant bits are the
 * top two bits of byte 8, the first byte of the lower half.
 */
static inline bool IsRfc9562Variant(hugeint_t value)
{
	return ((value.lower >> 56) & 0xC0) == 0x80;
}


/*
 * UuidExtractVersionPG implements Postgres' uuid_extract_version(uuid):
 * the version nibble for RFC 9562 variant UUIDs, NULL otherwise.  DuckDB's
 * built-in uuid_extract_version skips the variant check, so for example a
 * nil UUID yields 0 instead of NULL.
 */
inline void UuidExtractVersionPG(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input_vector = args.data[0];

	UnaryExecutor::ExecuteWithNulls<hugeint_t, int16_t>(
		input_vector, result, args.size(),
		[&](hugeint_t value, ValidityMask &mask, idx_t idx) -> int16_t {
			if (!IsRfc9562Variant(value)) {
				mask.SetInvalid(idx);
				return 0;
			}

			return static_cast<int16_t>((GetRawUuidUpper(value) >> 12) & 0x0F);
		});
}


/*
 * UuidExtractTimestampPG implements Postgres' uuid_extract_timestamp(uuid):
 * a timestamp for version 1 and version 7 RFC 9562 UUIDs, NULL otherwise.
 * DuckDB's built-in uuid_extract_timestamp errors for any version other
 * than 7, where Postgres returns the embedded timestamp for version 1 and
 * NULL for the rest.
 *
 * The second argument is PG_VERSION_NUM of the Postgres that planned the
 * query.  Version 7 UUIDs only yield a timestamp on Postgres 18+; on
 * Postgres 17 uuid_extract_timestamp returns NULL for them, so the branch is
 * gated on the caller's version to keep pushdown results identical to local
 * evaluation on either release.
 */
inline void UuidExtractTimestampPG(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input_vector = args.data[0];
	auto &pg_version_vector = args.data[1];

	/* microseconds between the Gregorian epoch (1582-10-15) and 1970-01-01 */
	constexpr int64_t GREGORIAN_TO_UNIX_EPOCH_US = 12219292800000000LL;

	BinaryExecutor::ExecuteWithNulls<hugeint_t, int32_t, timestamp_tz_t>(
		input_vector, pg_version_vector, result, args.size(),
		[&](hugeint_t value, int32_t pg_version, ValidityMask &mask, idx_t idx) -> timestamp_tz_t {
			if (!IsRfc9562Variant(value)) {
				mask.SetInvalid(idx);
				return timestamp_tz_t(0);
			}

			uint64_t upper = GetRawUuidUpper(value);
			uint64_t version = (upper >> 12) & 0x0F;

			if (version == 1) {
				/* 60-bit count of 100-ns intervals since the Gregorian epoch */
				uint64_t time_low = upper >> 32;
				uint64_t time_mid = (upper >> 16) & 0xFFFF;
				uint64_t time_hi = upper & 0x0FFF;
				uint64_t tms = (time_hi << 48) | (time_mid << 32) | time_low;

				return timestamp_tz_t(static_cast<int64_t>(tms / 10) -
									  GREGORIAN_TO_UNIX_EPOCH_US);
			}

			if (version == 7 && pg_version >= 180000) {
				/* 48-bit count of milliseconds since the Unix epoch */
				uint64_t tms = upper >> 16;

				return timestamp_tz_t(static_cast<int64_t>(tms) * 1000);
			}

			mask.SetInvalid(idx);
			return timestamp_tz_t(0);
		});
}


/*
* Postgres and DuckDB have different behavior for the SUBSTRING function when
* the length or offset is negative. This function implements the Postgres
* behavior for the SUBSTRING function.
*/
inline void SubstringPG(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input_vector = args.data[0];
	auto &offset_vector = args.data[1];

	if (args.ColumnCount() == 3)
	{
		auto &length_vector = args.data[2];

		TernaryExecutor::Execute<string_t, int64_t, int64_t, string_t>(
			input_vector, offset_vector, length_vector, result, args.size(),
			[&](string_t input_string, int64_t offset, int64_t length)
		{
			int64_t adjustedStartOffset = offset;
			int64_t adjustedLength = length;

			if (length < 0)
			{
				/* similar to Postgres, do not allow negative lengths */
				throw InvalidInputException("negative substring length not allowed");
			}

			/*
			* Similar to Postgres, adjust the start offset to 0 if it is less than 0.
			* Then, also adjust the length to the sum of the offset and the length.
			* See the detailed discussion:
			* https://www.postgresql.org/message-id/72911.1709703729%40sss.pgh.pa.us
			*/
			if (offset < 0)
			{
				adjustedStartOffset = 0;

				int sum = offset + length;
				adjustedLength = sum;
			}

			return SubstringUnicode(result, input_string, adjustedStartOffset, adjustedLength);
		});
	} else
	{
		BinaryExecutor::Execute<string_t, int64_t, string_t>(
		input_vector, offset_vector, result, args.size(),
		[&](string_t input_string, int64_t offset)
		{

			/*
			* Similar to Postgres, adjust the start offset to 1 if it is less than 1.
			* See https://github.com/postgres/postgres/blob/86a2d2a321215797abd1c67d9f2c52510423a97a/src/backend/utils/adt/varlena.c#L898C2-L898C17
			*/
			int64_t adjustedStartOffset = MaxValue<int64_t>(1, offset);

			return SubstringUnicode(result, input_string, adjustedStartOffset, NumericLimits<uint32_t>::Maximum());
		});
	}
}


/*
 * NthSuffixScalarFun implements the nth_suffix function which adds the
 * appropriate suffix to a number. We use this in the to_char implementation.
 */
static void
NthSuffixScalarFun(DataChunk &args, ExpressionState &state, Vector &result) {
    auto &values = args.data[0];

    UnaryExecutor::Execute<int32_t, string_t>(
	    values, result, args.size(),
	    [&](int32_t value) {
			if (value >= 11 && value <= 13)
				return StringVector::AddString(result, "th");
			if (value % 10 == 1)
				return StringVector::AddString(result, "st");
			if (value % 10 == 2)
				return StringVector::AddString(result, "nd");
			if (value % 10 == 3)
				return StringVector::AddString(result, "rd");
			else
				return StringVector::AddString(result, "th");
        });
}


/*
* Get any type and return NULL for the same type.
*/
static void NullifyAnyType(DataChunk &args, ExpressionState &state, Vector &result)
{
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::SetNull(result, true);
}

/*
 * Call ST_AsHexWKB on a geometry blob.
 */
Value
PgLakeGeometryToHexWKB(shared_ptr<DatabaseInstance> db, string_t input)
{
	static scalar_function_t st_ashexwkb = nullptr;

	try
	{
		if (st_ashexwkb == nullptr)
		{
			/* retrieve the st_ashexwkb function pointer once */
			Catalog &systemCatalog = Catalog::GetSystemCatalog(*db);
			CatalogTransaction data = CatalogTransaction::GetSystemTransaction(*db);
			SchemaCatalogEntry &schema = systemCatalog.GetSchema(data, DEFAULT_SCHEMA);
			optional_ptr<CatalogEntry> catalogEntry =
				schema.GetEntry(data, CatalogType::SCALAR_FUNCTION_ENTRY, "st_ashexwkb");

			if (!catalogEntry)
				throw InvalidInputException("Function with name st_ashexwkb not found");

			ScalarFunctionCatalogEntry& scalarFunctionCatalogEntry =
				catalogEntry->Cast<ScalarFunctionCatalogEntry>();

			ScalarFunctionSet scalarFunctionSet = scalarFunctionCatalogEntry.functions;
			ScalarFunction scalarFunction = scalarFunctionSet.GetFunctionByOffset(0);
			st_ashexwkb = scalarFunction.function;
		}

		/* create the input value */
		Value inputValue = Value::BLOB_RAW(input.GetString());

		/* create a chunk with 1 vector with 1 element */
		DataChunk inputChunk;
		inputChunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BLOB}, 1);
		inputChunk.SetCardinality(1);
		inputChunk.data[0].SetValue(0, inputValue);

		/* create a minimal, fake expression state */
		unique_ptr<Expression> expr =
			make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
		ExpressionExecutorState execState;
		unique_ptr<ExpressionState> exprState =
			ExpressionExecutor::InitializeState(*expr, execState);

		/* create result vector */
		Vector resultVector(LogicalType::VARCHAR, 1);

		/* call st_ashexwkb */
		st_ashexwkb(inputChunk, *exprState, resultVector);

		/* get the result value */
		return resultVector.GetValue(0);
	}
	catch (const std::exception& ex)
	{
		/*
		 * Catch the exception to prevent a crash. Not so much else we can do.
		 * We return a nonsense text that will likely trigger a parse error.
		 */
		ErrorData error(ex);

		PGDUCK_SERVER_DEBUG("Geometry conversion failed: %s", error.Message().c_str());

		return Value("<conversion error>");
	}
}


/*
 * NestedListBind resolves the return type for pg_nullify_nested_list
 * and pg_error_nested_list.  The return type is always the input type
 * (pass-through or NULL/error).
 */
static unique_ptr<FunctionData>
NestedListBind(ClientContext &context, ScalarFunction &bound_function,
			   vector<unique_ptr<Expression>> &arguments)
{
	bound_function.return_type = arguments[0]->return_type;
	return nullptr;
}


static int
ListDepth(const LogicalType &type)
{
	int depth = 0;
	LogicalType inner = type;

	while (inner.id() == LogicalTypeId::LIST)
	{
		inner = ListType::GetChildType(inner);
		depth++;
	}

	return depth;
}


/*
 * PgNullifyNestedListFun returns NULL for nested lists (depth > 1),
 * and passes through non-nested lists unchanged.  Used when the
 * out-of-range policy is CLAMP.
 */
static void
PgNullifyNestedListFun(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input = args.data[0];

	if (ListDepth(input.GetType()) <= 1)
	{
		result.Reference(input);
		return;
	}

	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::SetNull(result, true);
}


/*
 * PgErrorNestedListFun raises an error for nested lists (depth > 1),
 * and passes through non-nested lists unchanged.  Used when the
 * out-of-range policy is ERROR.
 */
static void
PgErrorNestedListFun(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input = args.data[0];

	if (ListDepth(input.GetType()) <= 1)
	{
		result.Reference(input);
		return;
	}

	throw InvalidInputException(
		"multidimensional arrays are not supported in Iceberg tables. "
		"Use out_of_range_values = 'clamp' to automatically replace "
		"multidimensional arrays with NULL.");
}


/*
 * IcebergComputeByteSize returns the in-memory byte footprint of a Datum,
 * used as a cheap proxy for the column-cap measurement on
 * ARRAY/STRUCT/MAP values.  Walks the vector and sums VARCHAR/BLOB
 * string_t sizes, recursing through LIST/MAP/STRUCT children and adding
 * fixed-width sizes for scalar leaves.
 *
 * STRUCT field byte sums are computed by recursing into each field's
 * vector at the same row index; LIST/MAP recurse over `entry.length`
 * children starting at `entry.offset` in the child vector.
 *
 * The per-tuple FDW path (IcebergSizeClampNestedDatum) measures the
 * PG-side varlena instead.  The two proxies disagree by O(container
 * framing) on the same input; borderline rows can flip outcome between
 * INSERT VALUES and INSERT..SELECT.  Both are deliberately approximate.
 */
static int64_t
IcebergComputeByteSize(Vector &v, idx_t row, idx_t row_count)
{
	if (v.GetVectorType() != VectorType::FLAT_VECTOR)
		v.Flatten(row_count);

	if (FlatVector::IsNull(v, row))
		return 0;

	auto &type = v.GetType();

	switch (type.id())
	{
		case LogicalTypeId::VARCHAR:
		case LogicalTypeId::BLOB:
		{
			auto data = FlatVector::GetData<string_t>(v);
			return (int64_t) data[row].GetSize();
		}

		case LogicalTypeId::LIST:
		case LogicalTypeId::MAP:
		{
			auto list_data = FlatVector::GetData<list_entry_t>(v);
			auto entry = list_data[row];
			auto &child = ListVector::GetEntry(v);
			idx_t child_size = ListVector::GetListSize(v);

			int64_t total = 0;

			for (idx_t i = 0; i < entry.length; i++)
				total += IcebergComputeByteSize(child, entry.offset + i,
												child_size);

			return total;
		}

		case LogicalTypeId::STRUCT:
		{
			auto &children = StructVector::GetEntries(v);
			int64_t total = 0;

			for (auto &child : children)
				total += IcebergComputeByteSize(*child, row, row_count);

			return total;
		}

		default:
			return (int64_t) GetTypeIdSize(type.InternalType());
	}
}


static void
IcebergByteSizeFun(DataChunk &args, ExpressionState &state, Vector &result)
{
	auto &input = args.data[0];
	idx_t count = args.size();

	if (input.GetVectorType() != VectorType::FLAT_VECTOR)
		input.Flatten(count);

	auto out = FlatVector::GetData<int64_t>(result);
	auto &out_validity = FlatVector::Validity(result);

	for (idx_t i = 0; i < count; i++)
	{
		if (FlatVector::IsNull(input, i))
		{
			out_validity.SetInvalid(i);
			continue;
		}
		out[i] = IcebergComputeByteSize(input, i, count);
	}
}


static unique_ptr<FunctionData>
IcebergByteSizeBind(ClientContext &context, ScalarFunction &bound_function,
					vector<unique_ptr<Expression>> &arguments)
{
	bound_function.return_type = LogicalType::BIGINT;
	return nullptr;
}


/*
 * IcebergSizeClampTextFun truncates a VARCHAR value at a UTF-8 character
 * boundary so its byte length does not exceed the second argument.  If the
 * limit is <= 0 the value is returned unchanged so callers can encode
 * "disabled" as 0.  Used to enforce Snowflake STRING/VARCHAR per-column
 * caps on the pushdown write path.
 *
 * Algorithm: if the input fits, return it.  Otherwise, walk back from
 * `limit` to the nearest UTF-8 leading byte (continuation bytes have
 * the bit pattern 10xxxxxx).  Worst case backs up at most 3 bytes,
 * since UTF-8 codepoints are at most 4 bytes long.
 */
static void
IcebergSizeClampTextFun(DataChunk &args, ExpressionState &state, Vector &result)
{
	BinaryExecutor::Execute<string_t, int32_t, string_t>(
		args.data[0], args.data[1], result, args.size(),
		[&](string_t input, int32_t limit) {
			auto data = input.GetData();
			auto size = (int64_t) input.GetSize();

			if (limit <= 0 || size <= (int64_t) limit)
				return StringVector::AddString(result, data, size);

			int64_t lim = (int64_t) limit;
			int64_t trim = lim;
			while (trim > 0 &&
				   (((unsigned char) data[trim]) & 0xC0) == 0x80)
			{
				trim--;
			}

			return StringVector::AddString(result, data, trim);
		});
}


/*
 * IcebergSizeClampBlobFun byte-truncates a BLOB value to the second
 * argument.  If the limit is <= 0 the value is returned unchanged.
 * Used to enforce Snowflake BINARY per-column caps on the pushdown
 * write path.
 */
static void
IcebergSizeClampBlobFun(DataChunk &args, ExpressionState &state, Vector &result)
{
	BinaryExecutor::Execute<string_t, int32_t, string_t>(
		args.data[0], args.data[1], result, args.size(),
		[&](string_t input, int32_t limit) {
			auto data = input.GetData();
			auto size = (int64_t) input.GetSize();

			if (limit <= 0 || size <= (int64_t) limit)
				return StringVector::AddStringOrBlob(result, data, size);

			return StringVector::AddStringOrBlob(result, data, (idx_t) limit);
		});
}


/*
 * IcebergSizeClampContainerPassthroughFun is the LIST-typed overload of the
 * size clamp/check functions.  It returns its first argument unchanged.
 *
 * Why this exists: the Iceberg size-clamp rewrite in pg_lake_engine derives
 * array nesting depth from the Postgres type OID.  A multi-dimensional array
 * (text[][], bytea[][], varchar[][]) shares the same OID as its 1-D
 * counterpart (Postgres does not encode dimensionality in the type system),
 * so the rewrite emits a single level of list_transform:
 *
 *   list_transform(col, _x0 -> iceberg_size_clamp_text(_x0, $cap))
 *
 * DuckDB, however, stores the value as a genuine nested list (VARCHAR[][]),
 * so _x0 binds as VARCHAR[] rather than a scalar VARCHAR.  Without a
 * LIST-typed overload the call fails to bind ("No function matches ...
 * iceberg_size_clamp_text(VARCHAR[], INTEGER)") and every write query for
 * such a column errors forever.
 *
 * Passing the list through unchanged is correct, not merely a bind fix:
 * multi-dimensional arrays cannot be represented in Iceberg at all, so the
 * pg_nullify_nested_list / pg_error_nested_list wrapper that runs *before*
 * the size-clamp wrapper has already reduced any depth>1 value to NULL
 * (clamp policy) or raised (error policy).  A value that still reaches this
 * overload is therefore NULL, and its scalar leaves never needed clamping
 * because the whole value is on its way to being stored as NULL -- exactly
 * how a multi-dimensional int[][] already behaves.  The scalar overload
 * continues to clamp genuine 1-D array leaves.
 */
static void
IcebergSizeClampContainerPassthroughFun(DataChunk &args, ExpressionState &state,
										Vector &result)
{
	result.Reference(args.data[0]);
}


/*
 * IcebergSizeCheckTextFun raises if a VARCHAR value's UTF-8 byte length
 * exceeds the second argument; otherwise passes through unchanged.  The
 * third argument is the source column name, included in the error message
 * for actionable diagnostics.  A non-positive limit disables the check.
 *
 * Counterpart to IcebergSizeClampTextFun, used on the pushdown write path
 * when the table's out_of_range_values policy is the default 'error'.
 */
static void
IcebergSizeCheckTextFun(DataChunk &args, ExpressionState &state, Vector &result)
{
	TernaryExecutor::Execute<string_t, int32_t, string_t, string_t>(
		args.data[0], args.data[1], args.data[2], result, args.size(),
		[&](string_t input, int32_t limit, string_t column_name) {
			auto data = input.GetData();
			auto size = (int64_t) input.GetSize();

			if (limit > 0 && size > (int64_t) limit)
				throw InvalidInputException(
					"value of column \"%s\" (text, %lld bytes) exceeds "
					"Snowflake STRING column limit (%d). "
					"Set out_of_range_values = 'clamp' on the table to "
					"truncate oversize values instead of erroring.",
					column_name.GetString().c_str(), (long long) size, limit);

			return StringVector::AddString(result, data, size);
		});
}


/*
 * IcebergSizeCheckBlobFun raises if a BLOB value exceeds the second
 * argument; otherwise passes through unchanged.  Counterpart to
 * IcebergSizeClampBlobFun.
 */
static void
IcebergSizeCheckBlobFun(DataChunk &args, ExpressionState &state, Vector &result)
{
	TernaryExecutor::Execute<string_t, int32_t, string_t, string_t>(
		args.data[0], args.data[1], args.data[2], result, args.size(),
		[&](string_t input, int32_t limit, string_t column_name) {
			auto data = input.GetData();
			auto size = (int64_t) input.GetSize();

			if (limit > 0 && size > (int64_t) limit)
				throw InvalidInputException(
					"value of column \"%s\" (bytea, %lld bytes) exceeds "
					"Snowflake BINARY column limit (%d). "
					"Set out_of_range_values = 'clamp' on the table to "
					"truncate oversize values instead of erroring.",
					column_name.GetString().c_str(), (long long) size, limit);

			return StringVector::AddStringOrBlob(result, data, size);
		});
}



static void LoadInternal(ExtensionLoader &loader) {

	/* dependent extensions to override -- XXX helper with autoload, maybe? */
	postgres_scanner_duckdb_cpp_init(loader);

    /* Register functions */
    auto to_date_function = ScalarFunction("to_date", {LogicalType::DOUBLE}, LogicalType::DATE, ToDateScalarFun);
    loader.RegisterFunction(to_date_function);

    auto acosh_function = ScalarFunction("acosh_pg", {LogicalType::DOUBLE}, LogicalType::DOUBLE, AcoshPG);
    loader.RegisterFunction(acosh_function);

	auto atanh_function = ScalarFunction("atanh_pg", {LogicalType::DOUBLE}, LogicalType::DOUBLE, AtanhPG);
	loader.RegisterFunction(atanh_function);

	auto initcap_function = ScalarFunction("initcap_pg", {LogicalType::VARCHAR}, LogicalType::VARCHAR, InitcapPG);
	loader.RegisterFunction(initcap_function);

	auto upper_function = ScalarFunction("upper_pg", {LogicalType::VARCHAR}, LogicalType::VARCHAR, AsciiCasePG<true>);
	loader.RegisterFunction(upper_function);

	auto lower_function = ScalarFunction("lower_pg", {LogicalType::VARCHAR}, LogicalType::VARCHAR, AsciiCasePG<false>);
	loader.RegisterFunction(lower_function);

	auto base64_encode_function = ScalarFunction("base64_encode_pg", {LogicalType::BLOB}, LogicalType::VARCHAR, Base64EncodePG);
	loader.RegisterFunction(base64_encode_function);

	auto base64_decode_function = ScalarFunction("base64_decode_pg", {LogicalType::VARCHAR}, LogicalType::BLOB, Base64DecodePG);
	loader.RegisterFunction(base64_decode_function);

	auto hex_decode_function = ScalarFunction("hex_decode_pg", {LogicalType::VARCHAR}, LogicalType::BLOB, HexDecodePG);
	loader.RegisterFunction(hex_decode_function);

	auto uuid_extract_timestamp_function = ScalarFunction("uuid_extract_timestamp_pg", {LogicalType::UUID, LogicalType::INTEGER}, LogicalType::TIMESTAMP_TZ, UuidExtractTimestampPG);
	loader.RegisterFunction(uuid_extract_timestamp_function);

	auto uuid_extract_version_function = ScalarFunction("uuid_extract_version_pg", {LogicalType::UUID}, LogicalType::SMALLINT, UuidExtractVersionPG);
	loader.RegisterFunction(uuid_extract_version_function);

	auto nullify_any_type = ScalarFunction("nullify_any_type", {LogicalType::ANY}, LogicalType::SQLNULL, NullifyAnyType);
	loader.RegisterFunction(nullify_any_type);

	auto throw_internal_error = ScalarFunction("pg_lake_throw_internal_error", {LogicalType::VARCHAR}, LogicalType::SQLNULL, ThrowInternalError);
	loader.RegisterFunction(throw_internal_error);

    auto lake_nth_suffix = ScalarFunction("lake_nth_suffix", {LogicalType::INTEGER}, LogicalType::VARCHAR, NthSuffixScalarFun);
    loader.RegisterFunction(lake_nth_suffix);

	ScalarFunctionSet substr("substring_pg");
	substr.AddFunction(ScalarFunction({LogicalType::VARCHAR, LogicalType::BIGINT}, LogicalType::VARCHAR, SubstringPG));
	substr.AddFunction(ScalarFunction({LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT}, LogicalType::VARCHAR, SubstringPG));
	loader.RegisterFunction(substr);

	{
		ScalarFunction pg_nullify_nested("pg_nullify_nested_list",
										{LogicalType::ANY},
										LogicalType::ANY,
										PgNullifyNestedListFun,
										NestedListBind);
		loader.RegisterFunction(pg_nullify_nested);

		ScalarFunction pg_error_nested("pg_error_nested_list",
									   {LogicalType::ANY},
									   LogicalType::ANY,
									   PgErrorNestedListFun,
									   NestedListBind);
		loader.RegisterFunction(pg_error_nested);
	}

	{
		/*
		 * Each size clamp/check function is registered as a set: the scalar
		 * overload that does the actual work, plus a LIST-typed overload that
		 * passes the value through.  The LIST overload lets the single-level
		 * list_transform the rewrite emits for a multi-dimensional array bind
		 * (its lambda variable is itself a list); see
		 * IcebergSizeClampContainerPassthroughFun for the full rationale.  The
		 * pass-through overloads reuse NestedListBind to resolve their return
		 * type to the (LIST) input type.
		 */
		ScalarFunctionSet iceberg_size_clamp_text("iceberg_size_clamp_text");
		iceberg_size_clamp_text.AddFunction(ScalarFunction(
			{LogicalType::VARCHAR, LogicalType::INTEGER},
			LogicalType::VARCHAR,
			IcebergSizeClampTextFun));
		iceberg_size_clamp_text.AddFunction(ScalarFunction(
			{LogicalType::LIST(LogicalType::ANY), LogicalType::INTEGER},
			LogicalType::LIST(LogicalType::ANY),
			IcebergSizeClampContainerPassthroughFun, NestedListBind));
		loader.RegisterFunction(iceberg_size_clamp_text);

		ScalarFunctionSet iceberg_size_clamp_blob("iceberg_size_clamp_blob");
		iceberg_size_clamp_blob.AddFunction(ScalarFunction(
			{LogicalType::BLOB, LogicalType::INTEGER},
			LogicalType::BLOB,
			IcebergSizeClampBlobFun));
		iceberg_size_clamp_blob.AddFunction(ScalarFunction(
			{LogicalType::LIST(LogicalType::ANY), LogicalType::INTEGER},
			LogicalType::LIST(LogicalType::ANY),
			IcebergSizeClampContainerPassthroughFun, NestedListBind));
		loader.RegisterFunction(iceberg_size_clamp_blob);

		ScalarFunctionSet iceberg_size_check_text("iceberg_size_check_text");
		iceberg_size_check_text.AddFunction(ScalarFunction(
			{LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::VARCHAR},
			LogicalType::VARCHAR,
			IcebergSizeCheckTextFun));
		iceberg_size_check_text.AddFunction(ScalarFunction(
			{LogicalType::LIST(LogicalType::ANY), LogicalType::INTEGER,
			 LogicalType::VARCHAR},
			LogicalType::LIST(LogicalType::ANY),
			IcebergSizeClampContainerPassthroughFun, NestedListBind));
		loader.RegisterFunction(iceberg_size_check_text);

		ScalarFunctionSet iceberg_size_check_blob("iceberg_size_check_blob");
		iceberg_size_check_blob.AddFunction(ScalarFunction(
			{LogicalType::BLOB, LogicalType::INTEGER, LogicalType::VARCHAR},
			LogicalType::BLOB,
			IcebergSizeCheckBlobFun));
		iceberg_size_check_blob.AddFunction(ScalarFunction(
			{LogicalType::LIST(LogicalType::ANY), LogicalType::INTEGER,
			 LogicalType::VARCHAR},
			LogicalType::LIST(LogicalType::ANY),
			IcebergSizeClampContainerPassthroughFun, NestedListBind));
		loader.RegisterFunction(iceberg_size_check_blob);

		ScalarFunction iceberg_byte_size(
			"iceberg_byte_size",
			{LogicalType::ANY},
			LogicalType::BIGINT,
			IcebergByteSizeFun,
			IcebergByteSizeBind);
		loader.RegisterFunction(iceberg_byte_size);
	}

	PgLakeUtilityFunctions::RegisterFunctions(loader);
	PgLakeFileSystemFunctions::RegisterFunctions(loader);

	/* Replace the S3 and HTTP file system with wrappers */
	auto &instance = loader.GetDatabaseInstance();
	auto &fs = instance.GetFileSystem();

	fs.UnregisterSubSystem("S3FileSystem");
	fs.RegisterSubSystem(
		make_uniq<PGLakeCachingFileSystem>(
			make_uniq<RegionAwareS3FileSystem>(BufferManager::GetBufferManager(instance))
		)
	);

	fs.UnregisterSubSystem("AzureBlobStorageFileSystem");
	fs.RegisterSubSystem(
		make_uniq<PGLakeCachingFileSystem>(
			make_uniq<AzureBlobStorageFileSystem>()
		)
	);

	fs.UnregisterSubSystem("AzureDfsStorageFileSystem");
	fs.RegisterSubSystem(
		make_uniq<PGLakeCachingFileSystem>(
			make_uniq<AzureDfsStorageFileSystem>()
		)
	);

	fs.UnregisterSubSystem("HTTPFileSystem");
	fs.RegisterSubSystem(
		make_uniq<PGLakeCachingFileSystem>(
			make_uniq<PgLakeHTTPFileSystem>()
		)
	);

	fs.UnregisterSubSystem("HuggingFaceFileSystem");
	fs.RegisterSubSystem(
		make_uniq<PGLakeCachingFileSystem>(
			make_uniq<HuggingFaceFileSystem>()
		)
	);

}

void DuckdbPglakeExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}

std::string DuckdbPglakeExtension::Name() {
	return "duckdb_pglake";
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(duckdb_pglake, loader) {
	LoadInternal(loader);
}

DUCKDB_EXTENSION_API const char *duckdb_pglake_version() {
	return duckdb::DuckDB::LibraryVersion();
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_decimal_to_string(duckdb_decimal input) {
	duckdb::hugeint_t value;
	value.upper = input.value.upper;
	value.lower = input.value.lower;
	return strdup(duckdb::Decimal::ToString(value, input.width, input.scale).c_str());
}


DUCKDB_EXTENSION_API const char * duckdb_pglake_uuid_to_string(duckdb_hugeint input) {
	duckdb::hugeint_t value;
	value.upper = input.upper;
	value.lower = input.lower;
	return strdup(duckdb::UUID::ToString(value).c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_hugeint_to_string(duckdb_hugeint input) {
	duckdb::hugeint_t value;
	value.upper = input.upper;
	value.lower = input.lower;
	return strdup(duckdb::Hugeint::ToString(value).c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_uhugeint_to_string(duckdb_uhugeint input) {
	duckdb::uhugeint_t value;
	value.upper = input.upper;
	value.lower = input.lower;
	return strdup(duckdb::Uhugeint::ToString(value).c_str());
}


DUCKDB_EXTENSION_API const char * duckdb_pglake_timestamp_to_string(duckdb_timestamp input) {
	return strdup(duckdb::Timestamp::ToString(duckdb::timestamp_t(input.micros)).c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_timestamp_ns_to_string(duckdb_timestamp input) {
	duckdb::Value v = duckdb::Value::TIMESTAMPNS(duckdb::timestamp_ns_t(input.micros));
	return strdup(v.ToString().c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_timestamp_ms_to_string(duckdb_timestamp input) {
	duckdb::Value v = duckdb::Value::TIMESTAMPMS(duckdb::timestamp_ms_t(input.micros));
	return strdup(v.ToString().c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_timestamp_sec_to_string(duckdb_timestamp input) {
	duckdb::Value v = duckdb::Value::TIMESTAMPSEC(duckdb::timestamp_sec_t(input.micros));
	return strdup(v.ToString().c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_timestamp_tz_to_string(duckdb_timestamp input) {
	duckdb::Value v = duckdb::Value::TIMESTAMPTZ(duckdb::timestamp_tz_t(input.micros));
	return strdup(v.ToString().c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_interval_to_string(duckdb_interval input) {
    duckdb::interval_t interval;
    interval.months = input.months;
    interval.days = input.days;
    interval.micros = input.micros;
	return strdup(duckdb::Interval::ToString(interval).c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_time_to_string(duckdb_time input) {
	return strdup(duckdb::Time::ToString(duckdb::dtime_t(input.micros)).c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_time_tz_to_string(duckdb_time_tz input) {
	duckdb::Value v = duckdb::Value::TIMETZ(duckdb::dtime_tz_t(input.bits));
	return strdup(v.ToString().c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_date_to_string(duckdb_date input) {
	return strdup(duckdb::Date::ToString(duckdb::date_t(input.days)).c_str());
}

DUCKDB_EXTENSION_API const char * duckdb_pglake_geometry_to_string(duckdb_database database, duckdb_string_t input) {
	duckdb::DatabaseWrapper *wrapper = reinterpret_cast<duckdb::DatabaseWrapper *>(database);
	duckdb::shared_ptr<duckdb::DatabaseInstance> db = wrapper->database->instance;

	duckdb::string_t data = *(duckdb::string_t *)(&input);
	duckdb::Value hexWKB = PgLakeGeometryToHexWKB(db, data);

	return strdup(hexWKB.ToString().c_str());
}

DUCKDB_EXTENSION_API int duckdb_pglake_geometry_get_srid(duckdb_logical_type type) {
	if (!type) {
		return 0;
	}
	auto *logical_type = reinterpret_cast<duckdb::LogicalType *>(type);
	if (logical_type->id() != duckdb::LogicalTypeId::GEOMETRY) {
		return 0;
	}
	if (!duckdb::GeoType::HasCRS(*logical_type)) {
		return 0;
	}
	auto &crs = duckdb::GeoType::GetCRS(*logical_type);
	auto &identifier = crs.GetIdentifier();

	// Handle AUTHORITY:NUMERIC_CODE format (e.g. "EPSG:4326")
	auto colon = identifier.find(':');
	if (colon != std::string::npos) {
		try {
			return std::stoi(identifier.substr(colon + 1));
		} catch (...) {
			// Not a numeric code, fall through to well-known identifier check
		}
	}

	// Handle well-known non-numeric CRS identifiers
	if (identifier == "OGC:CRS84") {
		return 4326;
	}

	return 0;
}

DUCKDB_EXTENSION_API void duckdb_pglake_set_output_verbose(bool verbose) {
	PgLakePgcompatIsOutputVerbose = verbose;
}

DUCKDB_EXTENSION_API void duckdb_pglake_init_connection(duckdb_connection connection, int64_t connectionId) {
	duckdb::Connection *conn = reinterpret_cast<duckdb::Connection *>(connection);

	shared_ptr<PgLakeQueryListener> queryListener =
		conn->context->registered_state->GetOrCreate<duckdb::PgLakeQueryListener>("pg_lake_query_listener");

	queryListener->connectionId = connectionId;

	/*
	 * Enable the progress bar by default for every pgduck session.  The
	 * progress aggregator only writes to ClientContext::query_progress
	 * when the bar is on, so without this default pg_lake_query_progress
	 * silently returns -1 / 0 / 0 even though everything else is wired
	 * up.  The cost is one walk over the executor's pipelines per task
	 * iteration; wait_time does not avoid it, it only decides when a
	 * bar would start printing.  Clients that would rather not pay it can
	 * issue `SET enable_progress_bar = false` per session.
	 * print_progress_bar stays off because pgduck does not have a
	 * controlling terminal to render to anyway.
	 */
	duckdb::ClientConfig::GetConfig(*conn->context).enable_progress_bar = true;
	duckdb::ClientConfig::GetConfig(*conn->context).print_progress_bar = false;
}

}

#ifndef DUCKDB_EXTENSION_MAIN
#error DUCKDB_EXTENSION_MAIN not defined
#endif

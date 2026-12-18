#include "catch.hpp"

#include <brotli/decode.h>

#include <memory>
#include <vector>

using namespace duckdb_brotli;
using namespace std;

TEST_CASE("Brotli rejects an invalid block switch", "[brotli]") {
	const uint8_t encoded[] = {0x20, 0x00, 0x10, 0x41, 0x41, 0x41, 0xfc, 0xff, 0xff, 0x07, 0x00,
	                           0x22, 0x28, 0xf0, 0x0b, 0x60, 0xf7, 0xf4, 0x1f, 0x00, 0x00, 0x00};
	vector<uint8_t> decoded(1U << 24);
	auto decoder = unique_ptr<BrotliDecoderState, decltype(&BrotliDecoderDestroyInstance)>(
	    BrotliDecoderCreateInstance(nullptr, nullptr, nullptr), BrotliDecoderDestroyInstance);
	REQUIRE(decoder != nullptr);

	const uint8_t *nextInput = encoded;
	uint8_t *nextOutput = decoded.data();
	size_t availableInput = sizeof(encoded);
	size_t availableOutput = decoded.size();
	size_t totalOutput = 0;
	BrotliDecoderResult result = BrotliDecoderDecompressStream(decoder.get(), &availableInput, &nextInput,
	                                                           &availableOutput, &nextOutput, &totalOutput);

	REQUIRE(result == BROTLI_DECODER_RESULT_ERROR);
	REQUIRE(BrotliDecoderGetErrorCode(decoder.get()) == BROTLI_DECODER_ERROR_FORMAT_BLOCK_SWITCH);
	REQUIRE(totalOutput == decoded.size());
}

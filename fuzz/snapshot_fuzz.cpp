// Catalog snapshot decoding on arbitrary bytes
// (docs/contracts/metadata.md, "Snapshot").
//
// Checked properties: decoding fails only with corrupt_data or
// unsupported_format; a decoded snapshot re-encodes to bytes that decode to
// the same state and applied offset, and that encoding is canonical.

#include <cstdint>

#include "base/assert.hpp"
#include "catalog/metadata_codec.hpp"

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    using namespace rivet;
    using namespace rivet::catalog;
    const ByteSpan input(reinterpret_cast<const std::byte*>(data), size);  // NOLINT: fuzzer ABI
    const Result<Snapshot> snapshot = decode_snapshot(input);
    if (!snapshot.ok()) {
        RIVET_ASSERT(snapshot.code() == ErrorCode::corrupt_data
                         || snapshot.code() == ErrorCode::unsupported_format,
                     "decoding fails only with corrupt_data or unsupported_format");
        return 0;
    }
    const Bytes encoded = encode_snapshot(*snapshot);
    const Result<Snapshot> again = decode_snapshot(encoded);
    RIVET_ASSERT(again.ok(), "an encoded snapshot decodes");
    RIVET_ASSERT(again->state == snapshot->state, "the state survives a round trip");
    RIVET_ASSERT(again->applied_offset == snapshot->applied_offset, "so does the applied offset");
    RIVET_ASSERT(encode_snapshot(*again) == encoded, "encoding is canonical");
    return 0;
}

// FrameDecoder over an arbitrary byte stream delivered in arbitrary chunks
// (docs/contracts/wire-protocol.md sections 4-5).
//
// Input: byte 0 seeds the chunk sizes, byte 1 picks the payload limit, the
// rest is the stream. Checked properties:
//   * no frame and no buffered payload exceeds the limit;
//   * a chunk that yields no frame was consumed entirely;
//   * the frames produced, re-encoded, are exactly the bytes consumed
//     (nothing is dropped, duplicated or reordered across chunk boundaries);
//   * an error consumes nothing, poisons the decoder, and every later call
//     returns the same error and consumes nothing.

#include <array>
#include <cstdint>

#include "base/assert.hpp"
#include "protocol/frame_decoder.hpp"

namespace {

using rivet::Bytes;
using rivet::ByteSpan;
using namespace rivet::protocol;

constexpr std::array<std::uint32_t, 6> kLimits{0, 1, 24, 1024, kHandshakePayloadLimit, 1U << 20U};

// Deterministic chunk sizes in [1, 64].
std::size_t next_chunk(std::uint32_t& state) {
    state = state * 1664525U + 1013904223U;
    return 1 + (state >> 16U) % 64;
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size < 2) {
        return 0;
    }
    std::uint32_t chunk_state = data[0];
    const std::uint32_t limit = kLimits[data[1] % kLimits.size()];
    const ByteSpan stream(reinterpret_cast<const std::byte*>(data + 2),  // NOLINT: fuzzer ABI
                          size - 2);

    FrameDecoder decoder(limit);
    Bytes reencoded;
    std::size_t consumed = 0;
    std::size_t at = 0;
    while (at < stream.size()) {
        const std::size_t chunk = std::min(next_chunk(chunk_state), stream.size() - at);
        ByteSpan input = stream.subspan(at, chunk);
        at += chunk;
        for (;;) {
            const std::size_t before = input.size();
            auto next = decoder.next(input);
            if (!next.ok()) {
                RIVET_ASSERT(decoder.poisoned(), "an error poisons the decoder");
                RIVET_ASSERT(input.size() == before, "an error consumes nothing");
                // Offer the rest of the stream, then nothing at all.
                for (ByteSpan again : {stream.subspan(at - input.size()), ByteSpan{}}) {
                    const std::size_t offered = again.size();
                    const auto repeat = decoder.next(again);
                    RIVET_ASSERT(!repeat.ok() && repeat.code() == next.code(),
                                 "a poisoned decoder repeats its error");
                    RIVET_ASSERT(again.size() == offered, "a poisoned decoder consumes nothing");
                }
                RIVET_ASSERT(!decoder.at_frame_boundary(), "poisoned is not at a boundary");
                return 0;
            }
            consumed += before - input.size();
            RIVET_ASSERT(decoder.allocated_payload_bytes() <= limit,
                         "buffered payload stays within the limit");
            const std::optional<Frame>& produced = *next;
            if (!produced) {
                RIVET_ASSERT(input.empty(), "no frame means the chunk is used up");
                break;
            }
            const Frame& frame = *produced;
            RIVET_ASSERT(frame.payload.size() == frame.header.payload_size,
                         "payload has the declared size");
            RIVET_ASSERT(frame.header.payload_size <= limit, "frame within the limit");
            RIVET_ASSERT(input.size() < before, "a frame consumes input");
            const auto encoded = encode_frame(frame.header.type, frame.header.flags,
                                              frame.header.correlation_id, frame.payload);
            RIVET_ASSERT(encoded.ok(), "a decoded frame re-encodes");
            reencoded.insert(reencoded.end(), encoded->begin(), encoded->end());
        }
    }
    RIVET_ASSERT(consumed == stream.size(), "every byte was consumed");
    RIVET_ASSERT(reencoded.size() <= consumed, "frames come from consumed bytes");
    RIVET_ASSERT(std::equal(reencoded.begin(), reencoded.end(), stream.begin()),
                 "decoded frames reproduce the stream");
    RIVET_ASSERT(decoder.at_frame_boundary() == (reencoded.size() == consumed),
                 "only the incomplete tail is held back");
    return 0;
}

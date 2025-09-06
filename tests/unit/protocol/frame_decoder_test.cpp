#include "protocol/frame_decoder.hpp"

#include <cstdint>
#include <limits>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include "base/bytes.hpp"
#include "frame_builders.hpp"

namespace rivet::protocol {
namespace {

using test::concat;
using test::encode_raw_header;
using test::make_frame;

constexpr std::uint32_t kU32Max = std::numeric_limits<std::uint32_t>::max();

Frame frame_of(MessageType type, std::uint64_t correlation_id, std::string_view payload,
               FrameFlags flags = {}) {
    return Frame{.header = {.type = type,
                            .flags = flags,
                            .payload_size = static_cast<std::uint32_t>(payload.size()),
                            .correlation_id = correlation_id},
                 .payload = to_bytes(payload)};
}

Bytes encode(const Frame& frame) {
    return make_frame(frame.header.type, frame.header.correlation_id, frame.payload,
                      frame.header.flags);
}

Bytes encode_all(const std::vector<Frame>& frames) {
    Bytes out;
    for (const Frame& frame : frames) {
        const Bytes encoded = encode(frame);
        out.insert(out.end(), encoded.begin(), encoded.end());
    }
    return out;
}

// A stream mixing payload sizes (including zero), flags, an unknown message
// type and extreme correlation ids.
std::vector<Frame> sample_frames() {
    return {
        frame_of(MessageType::hello, 1, "hello"),
        frame_of(MessageType::publish, 2, ""),
        frame_of(static_cast<MessageType>(0x7777), 3, "x"),
        frame_of(MessageType::fetch, 4, std::string(37, 'f'), {.response = true}),
        frame_of(MessageType::heartbeat, std::numeric_limits<std::uint64_t>::max(), "end"),
    };
}

struct Decoded {
    std::vector<Frame> frames;
    Status status;
};

// Feeds each chunk in order, draining it, and stops at the first error.
Decoded decode_chunks(FrameDecoder& decoder, const std::vector<ByteSpan>& chunks) {
    Decoded out;
    for (ByteSpan chunk : chunks) {
        while (true) {
            Result<std::optional<Frame>> frame = decoder.next(chunk);
            if (!frame.ok()) {
                out.status = std::move(frame).error();
                return out;
            }
            if (!frame->has_value()) {
                EXPECT_TRUE(chunk.empty()) << "no frame returned while input remained";
                break;
            }
            out.frames.push_back(std::move(**frame));
        }
    }
    return out;
}

Result<std::optional<Frame>> next_from(FrameDecoder& decoder, ByteSpan bytes) {
    return decoder.next(bytes);
}

TEST(FrameDecoder, DecodesAFrameFedWhole) {
    const Frame expected = frame_of(MessageType::publish, 42, "payload");
    const Bytes stream = encode(expected);
    FrameDecoder decoder;
    ByteSpan input(stream);

    Result<std::optional<Frame>> frame = decoder.next(input);
    ASSERT_TRUE(frame.ok()) << frame.error().to_string();
    ASSERT_TRUE(frame->has_value());
    EXPECT_EQ(**frame, expected);
    EXPECT_TRUE(input.empty());
    EXPECT_TRUE(decoder.at_frame_boundary());
}

TEST(FrameDecoder, YieldsOneFramePerCallFromAChunkHoldingSeveral) {
    const std::vector<Frame> frames = sample_frames();
    const Bytes stream = encode_all(frames);
    FrameDecoder decoder;
    ByteSpan input(stream);
    std::size_t remaining = stream.size();

    for (const Frame& expected : frames) {
        Result<std::optional<Frame>> frame = decoder.next(input);
        ASSERT_TRUE(frame.ok());
        ASSERT_TRUE(frame->has_value());
        EXPECT_EQ(**frame, expected);
        // Nothing past the frame was consumed.
        remaining -= kFrameHeaderSize + expected.payload.size();
        EXPECT_EQ(input.size(), remaining);
    }
    Result<std::optional<Frame>> end = decoder.next(input);
    ASSERT_TRUE(end.ok());
    EXPECT_FALSE(end->has_value());
}

TEST(FrameDecoder, ReassemblesAStreamSplitAtEveryByteBoundary) {
    const std::vector<Frame> frames = sample_frames();
    const Bytes stream = encode_all(frames);
    const ByteSpan all(stream);

    for (std::size_t split = 0; split <= stream.size(); ++split) {
        FrameDecoder decoder;
        const Decoded decoded = decode_chunks(decoder, {all.first(split), all.subspan(split)});
        ASSERT_TRUE(decoded.status.ok()) << "split at " << split;
        EXPECT_EQ(decoded.frames, frames) << "split at " << split;
        EXPECT_TRUE(decoder.at_frame_boundary());
    }
}

TEST(FrameDecoder, ReassemblesAStreamSplitAtEveryPairOfByteBoundaries) {
    const std::vector<Frame> frames = sample_frames();
    const Bytes stream = encode_all(frames);
    const ByteSpan all(stream);

    for (std::size_t first = 0; first <= stream.size(); ++first) {
        for (std::size_t second = first; second <= stream.size(); ++second) {
            FrameDecoder decoder;
            const Decoded decoded = decode_chunks(
                decoder,
                {all.first(first), all.subspan(first, second - first), all.subspan(second)});
            ASSERT_TRUE(decoded.status.ok()) << first << "/" << second;
            ASSERT_EQ(decoded.frames, frames) << first << "/" << second;
        }
    }
}

TEST(FrameDecoder, ReassemblesAStreamFedOneByteAtATime) {
    const std::vector<Frame> frames = sample_frames();
    const Bytes stream = encode_all(frames);
    std::set<std::size_t> frame_ends;
    std::size_t end = 0;
    for (const Frame& frame : frames) {
        end += kFrameHeaderSize + frame.payload.size();
        frame_ends.insert(end);
    }

    FrameDecoder decoder;
    std::vector<Frame> decoded;
    for (std::size_t i = 0; i < stream.size(); ++i) {
        Result<std::optional<Frame>> frame = next_from(decoder, ByteSpan(stream).subspan(i, 1));
        ASSERT_TRUE(frame.ok()) << "byte " << i;
        if (frame->has_value()) {
            decoded.push_back(std::move(**frame));
        }
        EXPECT_EQ(decoder.at_frame_boundary(), frame_ends.contains(i + 1)) << "byte " << i;
    }
    EXPECT_EQ(decoded, frames);
}

TEST(FrameDecoder, ZeroLengthPayloadCompletesWithItsHeader) {
    const Bytes stream = concat({make_frame(MessageType::heartbeat, 1, {}),
                                 make_frame(MessageType::heartbeat, 2, {}),
                                 make_frame(MessageType::heartbeat, 3, {})});
    FrameDecoder decoder;
    ByteSpan input(stream);

    for (std::uint64_t id = 1; id <= 3; ++id) {
        Result<std::optional<Frame>> frame = decoder.next(input);
        ASSERT_TRUE(frame.ok());
        ASSERT_TRUE(frame->has_value()) << id;
        EXPECT_EQ((*frame)->header.correlation_id, id);
        EXPECT_TRUE((*frame)->payload.empty());
        EXPECT_EQ(input.size(), (3 - id) * kFrameHeaderSize);
    }
    EXPECT_EQ(decoder.allocated_payload_bytes(), 0U);
}

TEST(FrameDecoder, EmptyInputChangesNothing) {
    FrameDecoder decoder;
    Result<std::optional<Frame>> idle = next_from(decoder, {});
    ASSERT_TRUE(idle.ok());
    EXPECT_FALSE(idle->has_value());
    EXPECT_TRUE(decoder.at_frame_boundary());

    const Bytes stream = make_frame(MessageType::fetch, 5, as_bytes("abc"));
    ASSERT_FALSE(next_from(decoder, ByteSpan(stream).first(10))->has_value());
    ASSERT_FALSE(next_from(decoder, {})->has_value());
    Result<std::optional<Frame>> frame = next_from(decoder, ByteSpan(stream).subspan(10));
    ASSERT_TRUE(frame.ok());
    ASSERT_TRUE(frame->has_value());
    EXPECT_EQ(as_string_view((*frame)->payload), "abc");
}

TEST(FrameDecoder, AcceptsAPayloadExactlyAtTheLimit) {
    constexpr std::uint32_t kLimit = 1000;
    const Bytes payload(kLimit, std::byte{0x42});
    const Bytes stream = make_frame(MessageType::publish, 1, payload);
    FrameDecoder decoder(kLimit);

    const Decoded decoded = decode_chunks(decoder, {stream});
    ASSERT_TRUE(decoded.status.ok()) << decoded.status.error().to_string();
    ASSERT_EQ(decoded.frames.size(), 1U);
    EXPECT_EQ(decoded.frames[0].payload, payload);
}

TEST(FrameDecoder, RejectsAPayloadOneByteOverTheLimitFromTheHeaderAlone) {
    constexpr std::uint32_t kLimit = 1000;
    const Bytes header = encode_raw_header({.payload_size = kLimit + 1});
    FrameDecoder decoder(kLimit);
    ByteSpan input(header);

    Result<std::optional<Frame>> frame = decoder.next(input);
    ASSERT_FALSE(frame.ok());
    EXPECT_EQ(frame.code(), ErrorCode::resource_exhausted);
    EXPECT_EQ(decoder.allocated_payload_bytes(), 0U);
    EXPECT_EQ(input.size(), header.size());
}

TEST(FrameDecoder, ClampsItsLimitToTheHardMaximum) {
    FrameDecoder decoder(kU32Max);
    EXPECT_EQ(decoder.max_payload_size(), kMaxPayloadSize);
    decoder.set_max_payload_size(kMaxPayloadSize + 1);
    EXPECT_EQ(decoder.max_payload_size(), kMaxPayloadSize);
    EXPECT_EQ(FrameDecoder().max_payload_size(), kHandshakePayloadLimit);
}

TEST(FrameDecoder, DecodesAFrameAtTheHardMaximumAndRejectsOneByteMore) {
    Bytes payload(kMaxPayloadSize, std::byte{0x5A});
    payload.front() = std::byte{0x01};
    payload.back() = std::byte{0x02};
    const Bytes stream = make_frame(MessageType::publish, 9, payload);

    FrameDecoder decoder(kMaxPayloadSize);
    ByteSpan input(stream);
    Result<std::optional<Frame>> frame = decoder.next(input);
    ASSERT_TRUE(frame.ok()) << frame.error().to_string();
    ASSERT_TRUE(frame->has_value());
    EXPECT_TRUE(input.empty());
    EXPECT_TRUE((*frame)->payload == payload);

    FrameDecoder over(kMaxPayloadSize);
    Result<std::optional<Frame>> rejected =
        next_from(over, encode_raw_header({.payload_size = kMaxPayloadSize + 1}));
    EXPECT_EQ(rejected.code(), ErrorCode::resource_exhausted);
}

TEST(FrameDecoder, HostileDeclaredLengthsAreRejectedWithoutAllocating) {
    // UINT32_MAX - 23 makes header + payload exactly 2^32, which wraps a u32.
    const std::uint32_t wraps = kU32Max - std::uint32_t{kFrameHeaderSize} + 1U;
    for (const std::uint32_t declared : {kMaxPayloadSize + 1, wraps, kU32Max}) {
        FrameDecoder decoder(kMaxPayloadSize);
        const Bytes header = encode_raw_header({.payload_size = declared});
        ByteSpan input(header);
        Result<std::optional<Frame>> frame = decoder.next(input);
        ASSERT_FALSE(frame.ok()) << declared;
        EXPECT_EQ(frame.code(), ErrorCode::resource_exhausted) << declared;
        EXPECT_EQ(decoder.allocated_payload_bytes(), 0U) << declared;
    }
}

TEST(FrameDecoder, PayloadStorageGrowsWithBytesReceivedNotBytesDeclared) {
    constexpr std::uint32_t kDeclared = 1024U * 1024U;
    FrameDecoder decoder(kMaxPayloadSize);
    const Bytes header = encode_raw_header({.payload_size = kDeclared});
    ASSERT_FALSE(next_from(decoder, header)->has_value());
    EXPECT_EQ(decoder.allocated_payload_bytes(), 0U);

    const Bytes small(100, std::byte{0xAB});
    ASSERT_FALSE(next_from(decoder, small)->has_value());
    std::size_t received = small.size();
    EXPECT_GE(decoder.allocated_payload_bytes(), received);
    EXPECT_LE(decoder.allocated_payload_bytes(), 2 * received);

    const Bytes chunk(4096, std::byte{0xAB});
    std::optional<Frame> frame;
    while (!frame) {
        ByteSpan input(chunk);
        Result<std::optional<Frame>> step = decoder.next(input);
        ASSERT_TRUE(step.ok());
        received += chunk.size() - input.size();
        if (step->has_value()) {
            frame = std::move(*step).value();
            break;
        }
        EXPECT_LE(decoder.allocated_payload_bytes(), 2 * received);
        EXPECT_LE(decoder.allocated_payload_bytes(), kDeclared);
    }
    EXPECT_EQ(received, kDeclared);
    EXPECT_EQ(frame->payload.size(), kDeclared);
    EXPECT_LE(frame->payload.capacity(), kDeclared);
    // The payload left with the frame.
    EXPECT_EQ(decoder.allocated_payload_bytes(), 0U);
}

TEST(FrameDecoder, RejectsAForeignProtocolOnItsFirstByte) {
    // An HTTP request and a TLS ClientHello record sent to a plaintext port.
    for (const std::string_view probe :
         {std::string_view("GET / HTTP/1.1\r\n\r\n"), std::string_view("\x16\x03\x01")}) {
        FrameDecoder whole;
        ByteSpan input = as_bytes(probe);
        Result<std::optional<Frame>> frame = whole.next(input);
        ASSERT_FALSE(frame.ok());
        EXPECT_EQ(frame.code(), ErrorCode::protocol_error);
        EXPECT_EQ(input.size(), probe.size());

        FrameDecoder one_byte;
        EXPECT_EQ(next_from(one_byte, as_bytes(probe).first(1)).code(), ErrorCode::protocol_error);
    }
}

TEST(FrameDecoder, RejectsAnUnsupportedVersionBeforeTheHeaderCompletes) {
    const Bytes header = encode_raw_header({.version = 2});

    FrameDecoder five;
    ASSERT_TRUE(next_from(five, ByteSpan(header).first(5)).ok());

    FrameDecoder six;
    EXPECT_EQ(next_from(six, ByteSpan(header).first(6)).code(), ErrorCode::unsupported_version);
}

TEST(FrameDecoder, RejectsReservedFlagBits) {
    FrameDecoder decoder;
    const Result<std::optional<Frame>> frame =
        next_from(decoder, encode_raw_header({.flags = 1U << 5}));
    EXPECT_EQ(frame.code(), ErrorCode::protocol_error);
}

TEST(FrameDecoder, PoisonedDecoderRepeatsTheErrorAndConsumesNothing) {
    FrameDecoder decoder;
    const Result<std::optional<Frame>> first =
        next_from(decoder, encode_raw_header({.flags = 1U << 1}));
    ASSERT_FALSE(first.ok());
    ASSERT_EQ(first.code(), ErrorCode::protocol_error);
    EXPECT_TRUE(decoder.poisoned());
    EXPECT_FALSE(decoder.at_frame_boundary());

    decoder.set_max_payload_size(kMaxPayloadSize);
    const Bytes valid = make_frame(MessageType::hello, 1, {});
    for (int attempt = 0; attempt < 3; ++attempt) {
        ByteSpan input(valid);
        const Result<std::optional<Frame>> again = decoder.next(input);
        ASSERT_FALSE(again.ok());
        EXPECT_EQ(again.code(), first.code());
        EXPECT_EQ(again.error().message(), first.error().message());
        EXPECT_EQ(input.size(), valid.size());
    }
    EXPECT_EQ(next_from(decoder, {}).code(), ErrorCode::protocol_error);
}

TEST(FrameDecoder, DeliversFramesThatPrecedeAnError) {
    const std::vector<Frame> good{frame_of(MessageType::publish, 1, "a"),
                                  frame_of(MessageType::publish, 2, "b")};
    const Bytes stream = concat({encode_all(good), encode_raw_header({.magic = as_bytes("XXXX")}),
                                 encode(frame_of(MessageType::publish, 3, "c"))});
    FrameDecoder decoder;

    const Decoded decoded = decode_chunks(decoder, {stream});
    EXPECT_EQ(decoded.frames, good);
    EXPECT_EQ(decoded.status.code(), ErrorCode::protocol_error);
}

TEST(FrameDecoder, PassesUnknownMessageTypesThrough) {
    for (const std::uint16_t type : {std::uint16_t{0}, std::uint16_t{9}, std::uint16_t{0xFFFF}}) {
        const Frame expected = frame_of(static_cast<MessageType>(type), 7, "?");
        FrameDecoder decoder;
        const Decoded decoded = decode_chunks(decoder, {encode(expected)});
        ASSERT_TRUE(decoded.status.ok()) << type;
        ASSERT_EQ(decoded.frames.size(), 1U);
        EXPECT_EQ(decoded.frames[0], expected);
    }
}

TEST(FrameDecoder, LimitChangesApplyFromTheNextHeader) {
    // A frame already past its header keeps the limit it was accepted under.
    FrameDecoder decoder(100);
    const Bytes large = make_frame(MessageType::publish, 1, Bytes(100));
    ASSERT_FALSE(next_from(decoder, ByteSpan(large).first(kFrameHeaderSize + 10))->has_value());
    decoder.set_max_payload_size(10);
    Result<std::optional<Frame>> frame =
        next_from(decoder, ByteSpan(large).subspan(kFrameHeaderSize + 10));
    ASSERT_TRUE(frame.ok());
    ASSERT_TRUE(frame->has_value());
    EXPECT_EQ((*frame)->payload.size(), 100U);

    // The new limit applies to a header that completes after the change, even
    // if it had started arriving before.
    const Bytes eleven = encode_raw_header({.payload_size = 11});
    ASSERT_FALSE(next_from(decoder, ByteSpan(eleven).first(8))->has_value());
    decoder.set_max_payload_size(11);
    ASSERT_TRUE(next_from(decoder, ByteSpan(eleven).subspan(8)).ok());

    FrameDecoder lowered(11);
    ASSERT_FALSE(next_from(lowered, ByteSpan(eleven).first(8))->has_value());
    lowered.set_max_payload_size(10);
    EXPECT_EQ(next_from(lowered, ByteSpan(eleven).subspan(8)).code(),
              ErrorCode::resource_exhausted);
}

TEST(FrameDecoder, AtFrameBoundaryIsFalseWhilePartOfAFrameIsBuffered) {
    const Bytes stream = make_frame(MessageType::publish, 1, as_bytes("abc"));
    const ByteSpan all(stream);
    FrameDecoder decoder;
    EXPECT_TRUE(decoder.at_frame_boundary());

    ASSERT_FALSE(next_from(decoder, all.first(1))->has_value());
    EXPECT_FALSE(decoder.at_frame_boundary());

    // Header complete, payload outstanding.
    ASSERT_FALSE(next_from(decoder, all.subspan(1, kFrameHeaderSize - 1))->has_value());
    EXPECT_FALSE(decoder.at_frame_boundary());

    ASSERT_TRUE(next_from(decoder, all.subspan(kFrameHeaderSize))->has_value());
    EXPECT_TRUE(decoder.at_frame_boundary());
}

}  // namespace
}  // namespace rivet::protocol

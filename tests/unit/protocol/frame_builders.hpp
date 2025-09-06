#pragma once

// Builders for raw frame bytes in protocol tests, including headers that the
// production encoder refuses to produce.

#include <cstdint>
#include <initializer_list>
#include <utility>

#include <gtest/gtest.h>

#include "base/bytes.hpp"
#include "protocol/frame.hpp"

namespace rivet::protocol::test {

// Header fields as raw wire values.
struct RawHeader {
    ByteSpan magic = kFrameMagic;
    std::uint16_t version = kFrameVersion;
    std::uint16_t type = 1;
    std::uint32_t flags = 0;
    std::uint32_t payload_size = 0;
    std::uint64_t correlation_id = 1;
};

inline Bytes encode_raw_header(const RawHeader& h) {
    Bytes out;
    ByteWriter w(out);
    w.bytes(h.magic);
    w.u16(h.version);
    w.u16(h.type);
    w.u32(h.flags);
    w.u32(h.payload_size);
    w.u64(h.correlation_id);
    return out;
}

inline Bytes hex(std::initializer_list<unsigned> values) {
    Bytes out;
    for (const unsigned v : values) {
        out.push_back(static_cast<std::byte>(v));
    }
    return out;
}

inline Bytes make_frame(MessageType type, std::uint64_t correlation_id, ByteSpan payload,
                        FrameFlags flags = {}) {
    Result<Bytes> frame = encode_frame(type, flags, correlation_id, payload);
    EXPECT_TRUE(frame.ok()) << frame.error().to_string();
    return std::move(frame).value();
}

inline Bytes concat(std::initializer_list<ByteSpan> parts) {
    Bytes out;
    for (const ByteSpan part : parts) {
        out.insert(out.end(), part.begin(), part.end());
    }
    return out;
}

}  // namespace rivet::protocol::test

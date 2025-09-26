#pragma once

// Incremental reassembly of frames from a byte stream
// (docs/contracts/wire-protocol.md, sections 4 and 5).

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "protocol/frame.hpp"

namespace rivet::protocol {

// A complete frame with an owned payload.
struct Frame {
    FrameHeader header{};
    Bytes payload{};  // exactly header.payload_size bytes

    friend bool operator==(const Frame&, const Frame&) = default;
};

// Turns bytes read from a connection, in chunks of any size, into frames.
//
// Usage: after each socket read, call next() on the bytes read until it
// returns no frame; that means the chunk is used up. next() stops as soon as
// one frame is complete, so a chunk holding several frames yields them one per
// call, and a caller applying backpressure can stop between frames and keep
// the rest of its chunk. The decoder copies what it needs before next()
// returns and never keeps a view of caller memory.
//
// Bounds: at most one incomplete frame is buffered, i.e. at most
// kFrameHeaderSize + max_payload_size() bytes. A declared payload size above
// the limit is rejected as soon as the header completes, before any payload
// storage is allocated. Payload storage then grows with the bytes actually
// received, never past the declared size, so a peer cannot pin memory it has
// not sent.
//
// Errors are fatal for the stream, because frame alignment is lost. After the
// first error the decoder is poisoned: every later next() returns that error
// and consumes nothing.
//
// Not thread-safe; owned by the session that reads the connection.
class FrameDecoder {
  public:
    // Values above kMaxPayloadSize are clamped to it. The default suits a
    // connection that has not completed the Hello exchange.
    explicit FrameDecoder(std::uint32_t max_payload_size = kHandshakePayloadLimit) noexcept;

    // Consumes bytes from the front of `input` and returns the next complete
    // frame, or nullopt once `input` is used up without completing one. On
    // success `input` is advanced past the consumed bytes; on error it is left
    // unchanged. If allocation fails, std::bad_alloc propagates, with `input`
    // advanced past exactly the bytes the decoder has kept.
    [[nodiscard]] Result<std::optional<Frame>> next(ByteSpan& input);

    // Takes effect from the next frame whose header is not yet complete; a
    // frame already past its header keeps the limit it was accepted under.
    // Values above kMaxPayloadSize are clamped to it.
    void set_max_payload_size(std::uint32_t max_payload_size) noexcept;
    [[nodiscard]] std::uint32_t max_payload_size() const noexcept { return max_payload_size_; }

    // True when the decoder is not poisoned and holds no part of an incomplete
    // frame. False at end of stream means the peer stopped mid-frame.
    [[nodiscard]] bool at_frame_boundary() const noexcept;

    [[nodiscard]] bool poisoned() const noexcept { return error_.has_value(); }

    // Payload storage currently allocated, for per-connection memory accounting.
    [[nodiscard]] std::size_t allocated_payload_bytes() const noexcept {
        return payload_.capacity();
    }

  private:
    [[nodiscard]] Error poison(Error error);
    void reserve_payload(std::size_t additional, std::size_t declared);

    std::uint32_t max_payload_size_;
    std::array<std::byte, kFrameHeaderSize> header_bytes_{};
    std::size_t header_filled_ = 0;
    std::optional<FrameHeader> header_;  // set once the header is complete and valid
    Bytes payload_;
    std::optional<Error> error_;
};

}  // namespace rivet::protocol

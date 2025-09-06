#include "protocol/frame_decoder.hpp"

#include <algorithm>
#include <span>
#include <utility>

namespace rivet::protocol {

FrameDecoder::FrameDecoder(std::uint32_t max_payload_size) noexcept
    : max_payload_size_(std::min(max_payload_size, kMaxPayloadSize)) {}

void FrameDecoder::set_max_payload_size(std::uint32_t max_payload_size) noexcept {
    max_payload_size_ = std::min(max_payload_size, kMaxPayloadSize);
}

bool FrameDecoder::at_frame_boundary() const noexcept {
    return !poisoned() && header_filled_ == 0;
}

Result<std::optional<Frame>> FrameDecoder::next(ByteSpan& input) {
    if (error_) {
        return *error_;
    }

    if (!header_) {
        const std::size_t n = std::min(input.size(), kFrameHeaderSize - header_filled_);
        std::ranges::copy(input.first(n), std::span(header_bytes_).subspan(header_filled_).begin());
        header_filled_ += n;
        if (header_filled_ < kFrameHeaderSize) {
            const ByteSpan received = ByteSpan(header_bytes_).first(header_filled_);
            if (Status prefix = validate_frame_header_prefix(received); !prefix.ok()) {
                return poison(std::move(prefix).error());
            }
            input = input.subspan(n);
            return std::nullopt;
        }
        Result<FrameHeader> header = decode_frame_header(header_bytes_, max_payload_size_);
        if (!header.ok()) {
            return poison(std::move(header).error());
        }
        header_ = *header;
        // Commit the header before touching payload storage, so an allocation
        // failure below leaves `input` consistent with what the decoder kept.
        input = input.subspan(n);
    }

    const std::size_t missing = std::size_t{header_->payload_size} - payload_.size();
    const std::size_t n = std::min(input.size(), missing);
    if (n > 0) {
        reserve_payload(n);
        const ByteSpan chunk = input.first(n);
        payload_.insert(payload_.end(), chunk.begin(), chunk.end());
        input = input.subspan(n);
    }
    if (n < missing) {
        return std::nullopt;
    }

    Frame frame{.header = *header_, .payload = std::move(payload_)};
    header_.reset();
    header_filled_ = 0;
    payload_ = Bytes();
    return std::optional<Frame>(std::move(frame));
}

Error FrameDecoder::poison(Error error) {
    // A poisoned decoder never reads its buffers again; release them now.
    header_.reset();
    payload_ = Bytes();
    error_ = error;
    return error;
}

// Grows geometrically, so copying stays amortised linear, but never past the
// declared size. Capacity therefore stays within twice the bytes received.
void FrameDecoder::reserve_payload(std::size_t additional) {
    // Both terms are bounded by the declared size, itself at most kMaxPayloadSize.
    const std::size_t needed = payload_.size() + additional;
    if (needed <= payload_.capacity()) {
        return;
    }
    const std::size_t declared = header_->payload_size;
    payload_.reserve(std::min(declared, std::max(needed, 2 * payload_.capacity())));
}

}  // namespace rivet::protocol

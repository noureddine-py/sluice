#pragma once

// Owned byte buffers, non-owning views, and explicit little-endian encoding.
//
// Every on-disk and on-wire integer in Rivet is little-endian and is encoded
// and decoded through these helpers byte by byte; no code reinterprets a byte
// buffer as a native struct.

#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/error.hpp>

namespace rivet {

// Rivet targets 64-bit Linux only. File positions, offsets and buffer sizes
// are freely converted between std::size_t and std::uint64_t on that basis.
static_assert(sizeof(std::size_t) == sizeof(std::uint64_t), "Rivet requires a 64-bit platform");

using Bytes = std::vector<std::byte>;
using ByteSpan = std::span<const std::byte>;
using MutableByteSpan = std::span<std::byte>;

[[nodiscard]] inline ByteSpan as_bytes(std::string_view s) noexcept {
    return std::as_bytes(std::span<const char>(s.data(), s.size()));
}

// The view is valid only while `b` is.
[[nodiscard]] inline std::string_view as_string_view(ByteSpan b) noexcept {
    // Viewing bytes as chars is the one sanctioned reinterpretation: both are
    // byte-sized types with no alignment or representation constraints.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    return {reinterpret_cast<const char*>(b.data()), b.size()};
}

[[nodiscard]] inline Bytes to_bytes(std::string_view s) {
    const ByteSpan view = as_bytes(s);
    return {view.begin(), view.end()};
}

[[nodiscard]] inline std::string to_string(ByteSpan b) {
    return std::string(as_string_view(b));
}

constexpr void store_u16le(std::byte* dst, std::uint16_t v) noexcept {
    dst[0] = static_cast<std::byte>(v & 0xFFU);
    dst[1] = static_cast<std::byte>((v >> 8U) & 0xFFU);
}

constexpr void store_u32le(std::byte* dst, std::uint32_t v) noexcept {
    for (unsigned i = 0; i < 4; ++i) {
        dst[i] = static_cast<std::byte>((v >> (8U * i)) & 0xFFU);
    }
}

constexpr void store_u64le(std::byte* dst, std::uint64_t v) noexcept {
    for (unsigned i = 0; i < 8; ++i) {
        dst[i] = static_cast<std::byte>((v >> (8U * i)) & 0xFFU);
    }
}

[[nodiscard]] constexpr std::uint16_t load_u16le(const std::byte* src) noexcept {
    return static_cast<std::uint16_t>(std::to_integer<std::uint16_t>(src[0])
                                      | (std::to_integer<std::uint16_t>(src[1]) << 8U));
}

[[nodiscard]] constexpr std::uint32_t load_u32le(const std::byte* src) noexcept {
    std::uint32_t v = 0;
    for (unsigned i = 0; i < 4; ++i) {
        v |= std::to_integer<std::uint32_t>(src[i]) << (8U * i);
    }
    return v;
}

[[nodiscard]] constexpr std::uint64_t load_u64le(const std::byte* src) noexcept {
    std::uint64_t v = 0;
    for (unsigned i = 0; i < 8; ++i) {
        v |= std::to_integer<std::uint64_t>(src[i]) << (8U * i);
    }
    return v;
}

// Appends encoded fields to a caller-owned buffer. Length-prefixed writers
// require the caller to have validated the length against the prefix width;
// violating that is an invariant failure, not a runtime error.
class ByteWriter {
  public:
    explicit ByteWriter(Bytes& out) noexcept : out_(&out) {}

    void u8(std::uint8_t v) { out_->push_back(static_cast<std::byte>(v)); }
    void u16(std::uint16_t v);
    void u32(std::uint32_t v);
    void u64(std::uint64_t v);
    void i64(std::int64_t v) { u64(std::bit_cast<std::uint64_t>(v)); }
    void boolean(bool v) { u8(v ? 1 : 0); }
    void bytes(ByteSpan data) { out_->insert(out_->end(), data.begin(), data.end()); }

    // u16 length prefix followed by the bytes.
    void string16(std::string_view s);
    // u32 length prefix followed by the bytes.
    void bytes32(ByteSpan data);

    // Reserves `n` zero bytes and returns their position for a later patch.
    std::size_t reserve(std::size_t n);
    void patch_u32(std::size_t position, std::uint32_t v);
    void patch_u64(std::size_t position, std::uint64_t v);

    [[nodiscard]] std::size_t size() const noexcept { return out_->size(); }

  private:
    Bytes* out_;
};

// Bounds-checked cursor over an untrusted byte view. Every read either returns
// a value or an error carrying `error_code`; the cursor never reads past the
// end of the view. Returned views alias the underlying buffer.
class ByteReader {
  public:
    explicit ByteReader(ByteSpan data, ErrorCode error_code = ErrorCode::invalid_argument) noexcept
        : data_(data), error_code_(error_code) {}

    [[nodiscard]] Result<std::uint8_t> u8();
    [[nodiscard]] Result<std::uint16_t> u16();
    [[nodiscard]] Result<std::uint32_t> u32();
    [[nodiscard]] Result<std::uint64_t> u64();
    [[nodiscard]] Result<std::int64_t> i64();
    [[nodiscard]] Result<bool> boolean();
    [[nodiscard]] Result<ByteSpan> bytes(std::size_t n);

    // u16 length prefix; fails if the length exceeds `max_length`.
    [[nodiscard]] Result<std::string_view> string16(std::size_t max_length);
    // u32 length prefix; fails if the length exceeds `max_length`.
    [[nodiscard]] Result<ByteSpan> bytes32(std::size_t max_length);

    [[nodiscard]] Status skip(std::size_t n);
    // Fails unless every byte has been consumed.
    [[nodiscard]] Status expect_end() const;

    [[nodiscard]] std::size_t position() const noexcept { return position_; }
    [[nodiscard]] std::size_t remaining() const noexcept { return data_.size() - position_; }
    [[nodiscard]] ByteSpan rest() const noexcept { return data_.subspan(position_); }

  private:
    [[nodiscard]] Status need(std::size_t n) const;

    ByteSpan data_;
    std::size_t position_ = 0;
    ErrorCode error_code_;
};

}  // namespace rivet

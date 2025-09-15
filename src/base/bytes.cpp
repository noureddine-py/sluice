#include "base/bytes.hpp"

#include <limits>

#include "base/assert.hpp"
#include "base/try.hpp"

namespace rivet {

void ByteWriter::u16(std::uint16_t v) {
    std::byte buf[2];
    store_u16le(buf, v);
    out_->insert(out_->end(), std::begin(buf), std::end(buf));
}

void ByteWriter::u32(std::uint32_t v) {
    std::byte buf[4];
    store_u32le(buf, v);
    out_->insert(out_->end(), std::begin(buf), std::end(buf));
}

void ByteWriter::u64(std::uint64_t v) {
    std::byte buf[8];
    store_u64le(buf, v);
    out_->insert(out_->end(), std::begin(buf), std::end(buf));
}

void ByteWriter::string16(std::string_view s) {
    RIVET_ASSERT(s.size() <= std::numeric_limits<std::uint16_t>::max(),
                 "string exceeds u16 length prefix");
    u16(static_cast<std::uint16_t>(s.size()));
    bytes(as_bytes(s));
}

void ByteWriter::bytes32(ByteSpan data) {
    RIVET_ASSERT(data.size() <= std::numeric_limits<std::uint32_t>::max(),
                 "byte string exceeds u32 length prefix");
    u32(static_cast<std::uint32_t>(data.size()));
    bytes(data);
}

std::size_t ByteWriter::reserve(std::size_t n) {
    const std::size_t position = out_->size();
    out_->resize(position + n);
    return position;
}

void ByteWriter::patch_u32(std::size_t position, std::uint32_t v) {
    const bool in_range = position <= out_->size() && out_->size() - position >= 4;
    RIVET_ASSERT(in_range, "patch_u32 outside written range");
    store_u32le(out_->data() + position, v);
}

void ByteWriter::patch_u64(std::size_t position, std::uint64_t v) {
    const bool in_range = position <= out_->size() && out_->size() - position >= 8;
    RIVET_ASSERT(in_range, "patch_u64 outside written range");
    store_u64le(out_->data() + position, v);
}

Status ByteReader::need(std::size_t n) const {
    if (remaining() < n) {
        return make_error(error_code_, "truncated input: need {} bytes at offset {}, {} available",
                          n, position_, remaining());
    }
    return {};
}

Result<std::uint8_t> ByteReader::u8() {
    RIVET_TRY(need(1));
    return std::to_integer<std::uint8_t>(data_[position_++]);
}

Result<std::uint16_t> ByteReader::u16() {
    RIVET_TRY(need(2));
    const std::uint16_t v = load_u16le(data_.data() + position_);
    position_ += 2;
    return v;
}

Result<std::uint32_t> ByteReader::u32() {
    RIVET_TRY(need(4));
    const std::uint32_t v = load_u32le(data_.data() + position_);
    position_ += 4;
    return v;
}

Result<std::uint64_t> ByteReader::u64() {
    RIVET_TRY(need(8));
    const std::uint64_t v = load_u64le(data_.data() + position_);
    position_ += 8;
    return v;
}

Result<std::int64_t> ByteReader::i64() {
    RIVET_ASSIGN_OR_RETURN(const std::uint64_t raw, u64());
    return std::bit_cast<std::int64_t>(raw);
}

Result<bool> ByteReader::boolean() {
    RIVET_ASSIGN_OR_RETURN(const std::uint8_t raw, u8());
    if (raw > 1) {
        return make_error(error_code_, "invalid boolean value {} at offset {}", raw, position_ - 1);
    }
    return raw == 1;
}

Result<ByteSpan> ByteReader::bytes(std::size_t n) {
    RIVET_TRY(need(n));
    const ByteSpan out = data_.subspan(position_, n);
    position_ += n;
    return out;
}

Result<std::string_view> ByteReader::string16(std::size_t max_length) {
    const std::size_t start = position_;
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t length, u16());
    if (length > max_length) {
        return make_error(error_code_, "string length {} at offset {} exceeds limit {}", length,
                          start, max_length);
    }
    RIVET_ASSIGN_OR_RETURN(const ByteSpan raw, bytes(length));
    return as_string_view(raw);
}

Result<ByteSpan> ByteReader::bytes32(std::size_t max_length) {
    const std::size_t start = position_;
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t length, u32());
    if (length > max_length) {
        return make_error(error_code_, "byte string length {} at offset {} exceeds limit {}",
                          length, start, max_length);
    }
    return bytes(length);
}

Status ByteReader::skip(std::size_t n) {
    RIVET_TRY(need(n));
    position_ += n;
    return {};
}

Status ByteReader::expect_end() const {
    if (remaining() != 0) {
        return make_error(error_code_, "{} unexpected trailing bytes at offset {}", remaining(),
                          position_);
    }
    return {};
}

}  // namespace rivet

#include "protocol/body_codec.hpp"

#include <limits>

#include "base/assert.hpp"

namespace rivet::protocol {

Result<EmptyResponse> EmptyResponse::decode(ByteSpan body) {
    return body::decode_body<EmptyResponse>(
        body, "empty response",
        [](ByteReader&) -> Result<EmptyResponse> { return EmptyResponse{}; });
}

namespace body {

Status check_size(std::string_view field, std::size_t size, std::size_t max) {
    if (size > max) {
        return make_error(ErrorCode::invalid_argument, "{} is {} bytes, limit {}", field, size,
                          max);
    }
    return {};
}

Status check_count(std::string_view field, std::size_t count, std::size_t max) {
    if (count > max) {
        return make_error(ErrorCode::invalid_argument, "{} has {} entries, limit {}", field, count,
                          max);
    }
    return {};
}

Result<std::string> read_string(ByteReader& in, std::size_t max_size) {
    RIVET_ASSIGN_OR_RETURN(const std::string_view s, in.string16(max_size));
    return std::string(s);
}

Result<std::uint32_t> read_count(ByteReader& in, std::size_t max, std::size_t min_encoded_size) {
    RIVET_ASSERT(min_encoded_size > 0, "list elements occupy at least one byte");
    const std::size_t start = in.position();
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t count, in.u32());
    if (count > max) {
        return make_error(ErrorCode::protocol_error,
                          "list of {} entries at offset {} exceeds the limit of {}", count, start,
                          max);
    }
    if (count > in.remaining() / min_encoded_size) {
        return make_error(ErrorCode::protocol_error,
                          "list of {} entries at offset {} cannot fit in the {} remaining bytes",
                          count, start, in.remaining());
    }
    return count;
}

void write_count(ByteWriter& out, std::size_t count) {
    RIVET_ASSERT(count <= std::numeric_limits<std::uint32_t>::max(),
                 "list count exceeds the u32 prefix");
    out.u32(static_cast<std::uint32_t>(count));
}

}  // namespace body
}  // namespace rivet::protocol

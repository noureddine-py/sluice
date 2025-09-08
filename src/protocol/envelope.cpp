#include "protocol/envelope.hpp"

#include <cstdint>
#include <string>
#include <string_view>

#include "base/assert.hpp"
#include "base/try.hpp"

namespace rivet::protocol {
namespace {

bool is_utf8_continuation(char c) {
    return (static_cast<unsigned char>(c) & 0xC0U) == 0x80U;
}

// The longest prefix of `s` that fits in `max` bytes without splitting a UTF-8
// sequence. A sequence is at most four bytes, so at most three are dropped.
std::string_view truncate_utf8(std::string_view s, std::size_t max) {
    if (s.size() <= max) {
        return s;
    }
    std::size_t end = max;
    for (int dropped = 0; dropped < 3 && end > 0 && is_utf8_continuation(s[end]); ++dropped) {
        --end;
    }
    return s.substr(0, end);
}

}  // namespace

void encode_ok_envelope(ByteWriter& out) {
    out.u16(static_cast<std::uint16_t>(ErrorCode::ok));
    out.string16({});
}

void encode_error_envelope(const Error& error, ByteWriter& out) {
    RIVET_ASSERT(error.code() != ErrorCode::ok, "error envelope with an ok code");
    out.u16(static_cast<std::uint16_t>(error.code()));
    out.string16(truncate_utf8(error.message(), kMaxErrorMessageSize));
}

Result<ResponseEnvelope> decode_response_envelope(ByteSpan payload) {
    ByteReader reader(payload, ErrorCode::protocol_error);
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t raw_code, reader.u16());
    RIVET_ASSIGN_OR_RETURN(const std::string_view message, reader.string16(kMaxErrorMessageSize));
    const ErrorCode code = error_code_from_wire(raw_code);
    if (code == ErrorCode::ok) {
        if (!message.empty()) {
            return make_error(ErrorCode::protocol_error,
                              "successful response carries an error message");
        }
        return ResponseEnvelope{.status = {}, .body = reader.rest()};
    }
    if (Status end = reader.expect_end(); !end.ok()) {
        return with_context(std::move(end).error(), "error response carries a body");
    }
    return ResponseEnvelope{.status = Error(code, std::string(message)), .body = {}};
}

}  // namespace rivet::protocol

#pragma once

// The response envelope (docs/contracts/wire-protocol.md, section 7.1). Every
// response payload, and every Goodbye payload, starts with
//
//   u16 error_code | string16 message | body (only when error_code is ok)
//
// Request payloads have no envelope.

#include <cstddef>

#include <rivet/error.hpp>

#include "base/bytes.hpp"

namespace rivet::protocol {

inline constexpr std::size_t kMaxErrorMessageSize = 4096;

// Appends the envelope of a successful response; the caller appends the body.
void encode_ok_envelope(ByteWriter& out);

// Appends a complete failed-response (or Goodbye) payload: nothing may follow
// it. A message longer than kMaxErrorMessageSize is truncated on a UTF-8 code
// point boundary. Aborts if error.code() is ok, because an error envelope must
// never read as a success.
void encode_error_envelope(const Error& error, ByteWriter& out);

// A response payload split into the peer's outcome and, on success, the body.
struct ResponseEnvelope {
    Status status;  // the peer's verdict; codes this build does not know are kept as-is
    ByteSpan body;  // aliases the decoded payload; empty unless status is ok
};

// Fails with protocol_error if the envelope itself is malformed: truncated, a
// message above kMaxErrorMessageSize, an ok code with a non-empty message, or
// bytes after an error. A well-formed error response is a success here, with
// the peer's error in `status`.
[[nodiscard]] Result<ResponseEnvelope> decode_response_envelope(ByteSpan payload);

}  // namespace rivet::protocol

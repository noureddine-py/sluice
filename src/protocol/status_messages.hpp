#pragma once

// ServerStatus (docs/contracts/wire-protocol.md, section 12.5). Codec shape:
// see body_codec.hpp.

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "protocol/frame.hpp"

namespace rivet::protocol {

inline constexpr std::size_t kMaxServerVersionSize = 64;
inline constexpr std::size_t kMaxNotReadyReasons = 64;
inline constexpr std::size_t kMaxNotReadyReasonSize = 256;

struct ServerStatusResponse {
    std::string server_version{};  // e.g. "rivetd 0.1.0"
    std::uint64_t incarnation = 0;
    std::uint64_t uptime_ms = 0;
    bool ready = false;
    std::vector<std::string> not_ready_reasons{};  // empty exactly when ready

    [[nodiscard]] Status validate() const;
    void encode(ByteWriter& out) const;
    [[nodiscard]] static Result<ServerStatusResponse> decode(ByteSpan body);

    friend bool operator==(const ServerStatusResponse&, const ServerStatusResponse&) = default;
};

// The request has an empty body.
struct ServerStatusRequest {
    static constexpr MessageType kType = MessageType::server_status;
    using Response = ServerStatusResponse;

    [[nodiscard]] Status validate() const { return {}; }
    void encode(ByteWriter& /*out*/) const {}
    [[nodiscard]] static Result<ServerStatusRequest> decode(ByteSpan body);

    friend bool operator==(const ServerStatusRequest&, const ServerStatusRequest&) = default;
};

}  // namespace rivet::protocol

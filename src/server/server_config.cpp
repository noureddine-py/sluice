#include "server/server_config.hpp"

#include "base/try.hpp"
#include "protocol/frame.hpp"
#include "protocol/hello.hpp"

namespace rivet::server {

Status ServerConfig::validate() const {
    if (listen_address.empty()) {
        return make_error(ErrorCode::invalid_argument, "listen_address is empty");
    }
    if (io_threads == 0) {
        return make_error(ErrorCode::invalid_argument, "io_threads must be at least 1");
    }
    if (max_connections == 0) {
        return make_error(ErrorCode::invalid_argument, "max_connections must be at least 1");
    }
    if (handshake_timeout <= std::chrono::milliseconds::zero()
        || idle_timeout <= std::chrono::milliseconds::zero()
        || drain_timeout <= std::chrono::milliseconds::zero()) {
        return make_error(ErrorCode::invalid_argument,
                          "handshake_timeout, idle_timeout and drain_timeout must be positive");
    }
    if (max_in_flight_requests == 0) {
        return make_error(ErrorCode::invalid_argument, "max_in_flight_requests must be at least 1");
    }
    if (max_payload_size < protocol::kMinAdvertisedPayloadSize
        || max_payload_size > protocol::kMaxPayloadSize) {
        return make_error(ErrorCode::invalid_argument, "max_payload_size must be in [{}, {}]",
                          protocol::kMinAdvertisedPayloadSize, protocol::kMaxPayloadSize);
    }
    if (max_outbound_bytes == 0) {
        return make_error(ErrorCode::invalid_argument, "max_outbound_bytes must be positive");
    }
    if (max_authentication_failures == 0) {
        return make_error(ErrorCode::invalid_argument,
                          "max_authentication_failures must be at least 1");
    }
    RIVET_TRY(quotas.validate());
    return topic_defaults.validate();
}

}  // namespace rivet::server

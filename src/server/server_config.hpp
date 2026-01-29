#pragma once

// Configuration of the network server: the listener, its sessions and their
// limits.
//
// Memory per connection is bounded by these settings. With P =
// max_payload_size, C = the receive limit the client advertised in Hello and
// N = max_in_flight_requests, a session holds at most
//   64 KiB of read buffer
//   + 24 + P            for the frame being reassembled
//   + N * (24 + P)      for the payloads of requests in flight
//   + max_outbound_bytes + N * (24 + C)  of queued responses,
// because the session stops reading the socket, without failing anything,
// while N requests are in flight or max_outbound_bytes are queued.

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>

#include <rivet/error.hpp>

#include "catalog/topic.hpp"
#include "server/quotas.hpp"

namespace rivet::server {

inline constexpr std::uint16_t kDefaultPort = 7480;

struct ServerConfig {
    // Loopback by default: serving other hosts is an explicit decision.
    std::string listen_address = "127.0.0.1";
    // 0 picks a free port; Server::port() reports the one bound.
    std::uint16_t port = kDefaultPort;
    // Threads running the I/O event loop. Sessions never block them; storage
    // work runs on the broker's pool.
    std::size_t io_threads = 2;
    // Connections served at once. Beyond this a new connection is sent
    // Goodbye resource_exhausted and closed without its data being processed.
    std::size_t max_connections = 1024;
    // A connection must complete Hello within this (Goodbye timed_out).
    std::chrono::milliseconds handshake_timeout{10'000};
    // A connection that has received nothing, and has nothing in flight or
    // queued, for this long is closed (Goodbye timed_out).
    std::chrono::milliseconds idle_timeout{600'000};
    // Advertised in Hello. At the limit the session stops reading the socket.
    std::uint32_t max_in_flight_requests = 32;
    // Largest request payload accepted; advertised in Hello.
    std::uint32_t max_payload_size = 16U << 20U;
    // Queued response bytes at which a session stops reading new requests
    // until the peer has drained some.
    std::size_t max_outbound_bytes = 8U << 20U;
    // How long a closing session (orderly shutdown or a protocol error) waits
    // for its in-flight requests and queued responses before it closes anyway.
    std::chrono::milliseconds drain_timeout{5'000};
    // The configuration of a topic created without overrides.
    catalog::TopicConfig topic_defaults{};
    // Failed Authenticate requests after which a connection is closed
    // (Goodbye unauthenticated).
    std::uint32_t max_authentication_failures = 5;
    // Per-principal limits.
    QuotaConfig quotas{};

    // invalid_argument naming the first setting out of range.
    [[nodiscard]] Status validate() const;
};

}  // namespace rivet::server

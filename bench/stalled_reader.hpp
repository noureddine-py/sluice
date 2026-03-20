#pragma once

// A connection that asks for data and never reads it, to measure the
// server's backpressure. It speaks the wire protocol directly, because the
// SDK always reads its responses: Hello, then `requests` pipelined fetches
// of up to `fetch_bytes` each, into a socket whose receive buffer is
// shrunk so the kernel absorbs little. The server should queue at most its
// outbound limit for the session and then stop reading it
// (src/server/server_config.hpp). Plaintext, unauthenticated servers only.

#include <cstdint>
#include <string>

#include <rivet/client.hpp>
#include <rivet/error.hpp>

namespace rivet::bench {

class StalledReader {
  public:
    [[nodiscard]] static Result<StalledReader> open(const ClientOptions& server,
                                                    const std::string& topic,
                                                    std::uint32_t partition, std::uint32_t requests,
                                                    std::uint32_t fetch_bytes);

    StalledReader(StalledReader&& other) noexcept;
    StalledReader& operator=(StalledReader&& other) noexcept;
    StalledReader(const StalledReader&) = delete;
    StalledReader& operator=(const StalledReader&) = delete;
    ~StalledReader();

  private:
    explicit StalledReader(int fd) noexcept : fd_(fd) {}
    int fd_ = -1;
};

}  // namespace rivet::bench

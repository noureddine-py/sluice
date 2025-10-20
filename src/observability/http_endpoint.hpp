#pragma once

// A minimal HTTP/1.1 responder for operational endpoints (/metrics, /livez,
// /readyz). It is not a general web server: GET only, one request per
// connection (Connection: close), request head at most 8 KiB, a 5 s deadline
// per connection, and at most `max_connections` at once. Anything else gets a
// short error status and the connection is closed.
//
// Runs on the caller's io_context. Thread-safe start/stop; handlers are
// called on that context's threads and must be quick and non-blocking.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>

#include <rivet/error.hpp>

namespace rivet::obs {

struct HttpResponse {
    int status = 200;
    std::string content_type = "text/plain; charset=utf-8";
    std::string body{};
};

struct HttpEndpointOptions {
    std::size_t max_connections = 64;
    std::size_t max_request_head = 8192;
    std::chrono::milliseconds deadline{5000};
};

class HttpEndpoint {
  public:
    // Called with the request path (query string removed). Return 404 for
    // unknown paths.
    using Handler = std::function<HttpResponse(std::string_view path)>;

    HttpEndpoint(asio::io_context& io, Handler handler, HttpEndpointOptions options = {});
    HttpEndpoint(const HttpEndpoint&) = delete;
    HttpEndpoint& operator=(const HttpEndpoint&) = delete;
    ~HttpEndpoint();

    // Binds and starts accepting. Port 0 picks a free port (see port()).
    [[nodiscard]] Status start(const asio::ip::tcp::endpoint& endpoint);
    // Stops accepting; connections in progress finish or hit their deadline.
    void stop();

    [[nodiscard]] std::uint16_t port() const noexcept { return port_.load(); }
    [[nodiscard]] std::size_t active_connections() const noexcept;

  private:
    // Shared with every connection coroutine, which may outlive this object
    // (for example while the io_context destroys pending frames).
    struct State;
    std::shared_ptr<State> state_;
    std::atomic<std::uint16_t> port_{0};
};

// Builds the response for the standard operational paths from two callbacks.
// /livez: 200 while the process can serve this request. /readyz: 200 with
// "ready" or 503 with the reasons, one per line. /metrics: Prometheus text.
struct OperationalHandlers {
    std::function<bool(std::string& reasons)> ready;
    std::function<std::string()> metrics;
};
[[nodiscard]] HttpEndpoint::Handler operational_handler(OperationalHandlers handlers);

}  // namespace rivet::obs

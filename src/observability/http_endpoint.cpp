#include "observability/http_endpoint.hpp"

#include <format>

#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/post.hpp>
#include <asio/read_until.hpp>
#include <asio/redirect_error.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/streambuf.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include "base/try.hpp"
#include "observability/log.hpp"

namespace rivet::obs {
namespace {

std::string_view reason_phrase(int status) {
    switch (status) {
        case 200:
            return "OK";
        case 400:
            return "Bad Request";
        case 404:
            return "Not Found";
        case 405:
            return "Method Not Allowed";
        case 431:
            return "Request Header Fields Too Large";
        case 503:
            return "Service Unavailable";
        default:
            return "Error";
    }
}

std::string serialise(const HttpResponse& r) {
    return std::format(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n"
        "Cache-Control: no-store\r\n\r\n{}",
        r.status, reason_phrase(r.status), r.content_type, r.body.size(), r.body);
}

HttpResponse plain(int status, std::string body) {
    return HttpResponse{.status = status, .body = std::move(body)};
}

}  // namespace

struct HttpEndpoint::State : std::enable_shared_from_this<State> {
    State(asio::io_context& io, Handler h, HttpEndpointOptions o)
        : acceptor(io), handler(std::move(h)), options(o) {}

    asio::ip::tcp::acceptor acceptor;
    Handler handler;
    HttpEndpointOptions options;
    std::atomic<std::size_t> active{0};

    asio::awaitable<void> accept_loop() {
        auto self = shared_from_this();
        for (;;) {
            asio::error_code ec;
            // Each connection gets its own strand, shared by its socket and its
            // deadline timer, so the timer can never race a socket operation.
            asio::ip::tcp::socket socket =
                co_await acceptor.async_accept(asio::make_strand(acceptor.get_executor()),
                                               asio::redirect_error(asio::use_awaitable, ec));
            if (ec) {
                if (ec == asio::error::operation_aborted || !acceptor.is_open()) {
                    co_return;
                }
                log_warn("http_accept_failed", {{"error", ec.message()}});
                continue;
            }
            if (active.load() >= options.max_connections) {
                asio::error_code ignored;
                socket.close(ignored);  // shed load without reading anything
                continue;
            }
            const auto strand = socket.get_executor();
            asio::co_spawn(strand,
                           serve(std::make_shared<asio::ip::tcp::socket>(std::move(socket))),
                           asio::detached);
        }
    }

    // The socket is shared with the deadline handler, which may run after this
    // coroutine has finished if the timer fired just before it was cancelled.
    asio::awaitable<void> serve(std::shared_ptr<asio::ip::tcp::socket> socket) {
        auto self = shared_from_this();
        active.fetch_add(1);
        struct Release {
            std::atomic<std::size_t>* n;
            ~Release() { n->fetch_sub(1); }
        } release{&active};

        // The deadline closes the socket, which aborts whichever operation is
        // pending; the timer is cancelled when the exchange finishes first.
        asio::steady_timer deadline(socket->get_executor(), options.deadline);
        deadline.async_wait([socket](const asio::error_code& ec) {
            if (!ec) {
                asio::error_code ignored;
                socket->close(ignored);
            }
        });

        asio::streambuf head(options.max_request_head);
        asio::error_code ec;
        co_await asio::async_read_until(*socket, head, "\r\n\r\n",
                                        asio::redirect_error(asio::use_awaitable, ec));
        HttpResponse response;
        if (ec == asio::error::not_found) {
            response = plain(431, "request head too large\n");
        } else if (ec) {
            deadline.cancel();
            co_return;  // peer went away or the deadline passed
        } else {
            const std::string_view text(static_cast<const char*>(head.data().data()),
                                        head.data().size());
            const std::string_view line = text.substr(0, text.find("\r\n"));
            const auto sp1 = line.find(' ');
            const auto sp2 = line.find(' ', sp1 == std::string_view::npos ? sp1 : sp1 + 1);
            if (sp1 == std::string_view::npos || sp2 == std::string_view::npos
                || !line.substr(sp2 + 1).starts_with("HTTP/1.")) {
                response = plain(400, "malformed request line\n");
            } else if (line.substr(0, sp1) != "GET") {
                response = plain(405, "only GET is supported\n");
            } else {
                std::string_view path = line.substr(sp1 + 1, sp2 - sp1 - 1);
                path = path.substr(0, path.find('?'));
                response = handler(path);
            }
        }
        const std::string wire = serialise(response);
        co_await asio::async_write(*socket, asio::buffer(wire),
                                   asio::redirect_error(asio::use_awaitable, ec));
        deadline.cancel();
        asio::error_code ignored;
        socket->shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
        socket->close(ignored);
    }
};

HttpEndpoint::HttpEndpoint(asio::io_context& io, Handler handler, HttpEndpointOptions options)
    : state_(std::make_shared<State>(io, std::move(handler), options)) {}

std::size_t HttpEndpoint::active_connections() const noexcept {
    return state_->active.load();
}

HttpEndpoint::~HttpEndpoint() {
    stop();
}

Status HttpEndpoint::start(const asio::ip::tcp::endpoint& endpoint) {
    asio::error_code ec;
    auto& acceptor = state_->acceptor;
    acceptor.open(endpoint.protocol(), ec);
    if (!ec) {
        acceptor.set_option(asio::socket_base::reuse_address(true), ec);
    }
    if (!ec) {
        acceptor.bind(endpoint, ec);
    }
    if (!ec) {
        acceptor.listen(asio::socket_base::max_listen_connections, ec);
    }
    if (ec) {
        return make_error(ErrorCode::unavailable, "cannot listen on {}:{}: {}",
                          endpoint.address().to_string(), endpoint.port(), ec.message());
    }
    port_.store(acceptor.local_endpoint().port());
    asio::co_spawn(acceptor.get_executor(), state_->accept_loop(), asio::detached);
    return {};
}

void HttpEndpoint::stop() {
    auto state = state_;
    asio::post(state->acceptor.get_executor(), [state] {
        asio::error_code ignored;
        state->acceptor.close(ignored);
    });
}

HttpEndpoint::Handler operational_handler(OperationalHandlers handlers) {
    return [h = std::move(handlers)](std::string_view path) -> HttpResponse {
        if (path == "/livez") {
            return plain(200, "live\n");
        }
        if (path == "/readyz") {
            std::string reasons;
            if (h.ready(reasons)) {
                return plain(200, "ready\n");
            }
            return plain(503, reasons.empty() ? "not ready\n" : reasons);
        }
        if (path == "/metrics") {
            return HttpResponse{.status = 200,
                                .content_type = "text/plain; version=0.0.4; charset=utf-8",
                                .body = h.metrics()};
        }
        return plain(404, "not found\n");
    };
}

}  // namespace rivet::obs

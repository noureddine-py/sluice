#include "stalled_reader.hpp"

#include <cerrno>
#include <format>
#include <netdb.h>
#include <sys/socket.h>
#include <system_error>
#include <unistd.h>
#include <utility>

#include "base/bytes.hpp"
#include "base/try.hpp"
#include "protocol/frame.hpp"
#include "protocol/hello.hpp"
#include "protocol/partition_messages.hpp"

namespace rivet::bench {
namespace {

std::string errno_text() {
    return std::error_code(errno, std::generic_category()).message();
}

template <typename Message>
Status append_frame(Bytes& out, const Message& message, std::uint64_t correlation_id) {
    Bytes body;
    ByteWriter w(body);
    message.encode(w);
    RIVET_ASSIGN_OR_RETURN(const Bytes frame,
                           protocol::encode_frame(Message::kType, {}, correlation_id, body));
    out.insert(out.end(), frame.begin(), frame.end());
    return {};
}

}  // namespace

Result<StalledReader> StalledReader::open(const ClientOptions& server, const std::string& topic,
                                          std::uint32_t partition, std::uint32_t requests,
                                          std::uint32_t fetch_bytes) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* found = nullptr;
    const std::string port = std::to_string(server.port);
    if (const int rc = ::getaddrinfo(server.host.c_str(), port.c_str(), &hints, &found); rc != 0) {
        return make_error(ErrorCode::connection_lost, "cannot resolve {}: {}", server.host,
                          ::gai_strerror(rc));
    }
    int fd = -1;
    std::string why = "no address";
    for (const addrinfo* a = found; a != nullptr && fd < 0; a = a->ai_next) {
        fd = ::socket(a->ai_family, a->ai_socktype | SOCK_CLOEXEC, a->ai_protocol);
        if (fd < 0) {
            why = errno_text();
            continue;
        }
        // Before connect(), so the advertised window starts small.
        const int small = 4096;
        (void)::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &small, sizeof(small));
        if (::connect(fd, a->ai_addr, a->ai_addrlen) != 0) {
            why = errno_text();
            ::close(fd);
            fd = -1;
        }
    }
    ::freeaddrinfo(found);
    if (fd < 0) {
        return make_error(ErrorCode::connection_lost, "cannot connect to {}:{}: {}", server.host,
                          server.port, why);
    }
    StalledReader reader(fd);

    Bytes out;
    std::uint64_t id = 1;
    RIVET_TRY(append_frame(out,
                           protocol::HelloRequest{.max_payload_size = 16U << 20U,
                                                  .client_name = "rivet-bench-stalled"},
                           id++));
    for (std::uint32_t i = 0; i < requests; ++i) {
        RIVET_TRY(append_frame(
            out,
            protocol::FetchRequest{
                .topic = topic, .partition = partition, .offset = 0, .max_bytes = fetch_bytes},
            id++));
    }
    for (std::size_t sent = 0; sent < out.size();) {
        const ssize_t n = ::send(reader.fd_, out.data() + sent, out.size() - sent, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n <= 0) {
            return make_error(ErrorCode::connection_lost, "sending to {}:{}: {}", server.host,
                              server.port, errno_text());
        }
        sent += static_cast<std::size_t>(n);
    }
    return reader;
}

StalledReader::StalledReader(StalledReader&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}

StalledReader& StalledReader::operator=(StalledReader&& other) noexcept {
    if (this != &other) {
        if (fd_ >= 0) {
            ::close(fd_);
        }
        fd_ = std::exchange(other.fd_, -1);
    }
    return *this;
}

StalledReader::~StalledReader() {
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

}  // namespace rivet::bench

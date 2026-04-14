// What connect() reports when connect_timeout cuts an attempt off (the rule
// in client.hpp, Client::connect). The core's step hook stands in for a slow
// resolver, a slow TCP connect or a server that stops answering, so every
// case is deterministic: the stalled step outlasts the deadline by far, and
// the attempts before it fail at once against a port nothing listens on.

#include <chrono>
#include <cstdint>
#include <string>

#include <asio/error_code.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/address.hpp>
#include <asio/ip/tcp.hpp>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <rivet/client.hpp>
#include <rivet/error.hpp>

#include "client/core.hpp"

namespace rivet::client {
namespace {

using std::chrono::milliseconds;
using ::testing::HasSubstr;

// Far beyond every connect deadline below.
constexpr milliseconds kStall{60'000};

// A port nothing listens on: bound, then released.
std::uint16_t unused_port() {
    asio::io_context io;
    asio::ip::tcp::acceptor probe(io, {asio::ip::make_address("127.0.0.1"), 0});
    return probe.local_endpoint().port();
}

ClientOptions options_for(std::uint16_t port) {
    ClientOptions o;
    o.host = "127.0.0.1";
    o.port = port;
    o.client_name = "connect-deadline-test";
    o.connect_timeout = milliseconds(400);
    // A refusal on loopback and this backoff take a few milliseconds, so the
    // second attempt always starts well within the deadline.
    o.reconnect_backoff_initial = milliseconds(5);
    o.reconnect_backoff_max = milliseconds(5);
    return o;
}

// Listens on 127.0.0.1:`port` without ever accepting: the kernel completes
// TCP handshakes into the backlog and nothing reads what arrives.
asio::error_code listen_silently(asio::ip::tcp::acceptor& acceptor, std::uint16_t port) {
    const asio::ip::tcp::endpoint endpoint(asio::ip::make_address("127.0.0.1"), port);
    asio::error_code ec;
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
    return ec;
}

// Stalls attempt `attempt` when it enters `step`; nothing else waits.
ConnectStepHook stall_at(std::uint32_t attempt, ConnectStep step) {
    return [attempt, step](std::uint32_t at_attempt, ConnectStep at_step) {
        return at_attempt == attempt && at_step == step ? kStall : milliseconds::zero();
    };
}

TEST(ConnectDeadlineTest, ACutOffBeforeTheServerIsReachedReportsTheEarlierFailure) {
    // The deadline passes during an attempt that has not reached the server;
    // that attempt learned nothing, so the refusal before it is the answer.
    for (const ConnectStep step : {ConnectStep::resolving, ConnectStep::connecting}) {
        SCOPED_TRACE(std::string(describe(step)));
        Core core(options_for(unused_port()), stall_at(2, step));
        const Status status = core.connect();
        ASSERT_FALSE(status.ok());
        EXPECT_EQ(status.code(), ErrorCode::unavailable) << status.error().to_string();
        EXPECT_THAT(status.error().message(), HasSubstr("refused"));
        EXPECT_THAT(status.error().message(),
                    HasSubstr("2 attempts within 400 ms; the last was cut off while "
                              + std::string(describe(step))));
        EXPECT_EQ(core.stats().connect_failures, 2U);
        core.close();
    }
}

TEST(ConnectDeadlineTest, ACutOffOnTheFirstAttemptIsATimeout) {
    // Nothing answered at all: the deadline is all there is to report.
    for (const ConnectStep step : {ConnectStep::resolving, ConnectStep::connecting}) {
        SCOPED_TRACE(std::string(describe(step)));
        Core core(options_for(unused_port()), stall_at(1, step));
        const Status status = core.connect();
        ASSERT_FALSE(status.ok());
        EXPECT_EQ(status.code(), ErrorCode::timed_out) << status.error().to_string();
        EXPECT_THAT(status.error().message(),
                    HasSubstr("timed out " + std::string(describe(step))));
        EXPECT_EQ(core.stats().connect_failures, 1U);
        core.close();
    }
}

TEST(ConnectDeadlineTest, ACutOffAfterTheServerWasReachedIsATimeout) {
    // The first attempt is refused; as the second starts, a listener that
    // never reads appears on the port. The second attempt reaches it and
    // waits for a Hello response that never comes: newer news than the
    // refusal, and a timeout.
    const std::uint16_t port = unused_port();
    asio::io_context io;
    asio::ip::tcp::acceptor silent(io);
    asio::error_code listen_error;
    Core core(options_for(port), [&](std::uint32_t attempt, ConnectStep step) {
        if (attempt == 2 && step == ConnectStep::resolving) {
            listen_error = listen_silently(silent, port);
        }
        return milliseconds::zero();
    });
    const Status status = core.connect();
    ASSERT_FALSE(listen_error) << listen_error.message();
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(status.code(), ErrorCode::timed_out) << status.error().to_string();
    EXPECT_THAT(status.error().message(), HasSubstr("timed out waiting for the Hello response"));
    EXPECT_EQ(core.stats().connect_failures, 2U);
    core.close();
}

}  // namespace
}  // namespace rivet::client

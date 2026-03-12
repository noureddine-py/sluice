// rivetctl against a real server, in-process (cli::run with captured
// streams and environment): help, malformed command lines, exit codes,
// unreachable servers and timeouts, every command end to end, the --json
// schemas, destructive confirmation, credentials, ACL denials and TLS.

#include "cli/cli.hpp"

#include <algorithm>
#include <chrono>
#include <fstream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ssl/context.hpp>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <rivet/client.hpp>
#include <rivet/consumer.hpp>

#include "cli/support/json_reader.hpp"
#include "client/support/client_fixture.hpp"
#include "integration/support/test_certs.hpp"
#include "security/tls.hpp"

namespace rivet::test {
namespace {

using std::chrono::milliseconds;
using ::testing::HasSubstr;
using ::testing::IsEmpty;
using ::testing::Not;
using Type = JsonValue::Type;

struct Outcome {
    int code = -1;
    std::string out;
    std::string err;
};

// Runs rivetctl with `args`, standard input `input` and environment `env`.
Outcome rivetctl(const std::vector<std::string>& args, const std::string& input = "",
                 const std::map<std::string, std::string>& env = {}) {
    std::istringstream in(input);
    std::ostringstream out;
    std::ostringstream err;
    cli::Io io{.in = in,
               .out = out,
               .err = err,
               .getenv = [&env](std::string_view name) -> std::optional<std::string> {
                   const auto it = env.find(std::string(name));
                   return it == env.end() ? std::nullopt : std::optional<std::string>(it->second);
               }};
    const int code = cli::run(args, io);
    return Outcome{.code = code, .out = out.str(), .err = err.str()};
}

std::vector<std::string> lines_of(const std::string& text) {
    std::vector<std::string> out;
    std::istringstream in(text);
    for (std::string line; std::getline(in, line);) {
        out.push_back(line);
    }
    return out;
}

JsonValue json_of(const std::string& text) {
    std::optional<JsonValue> v = parse_json(text);
    EXPECT_TRUE(v.has_value()) << "not JSON: " << text;
    return v.value_or(JsonValue{});
}

std::uint16_t unused_port() {
    asio::io_context io;
    asio::ip::tcp::acceptor probe(io, {asio::ip::make_address("127.0.0.1"), 0});
    return probe.local_endpoint().port();
}

class CliTest : public ClientFixture {
  protected:
    // rivetctl with --server pointing at the fixture's server.
    [[nodiscard]] Outcome ctl(std::vector<std::string> args, const std::string& input = "",
                              const std::map<std::string, std::string>& env = {}) const {
        args.insert(args.begin(), {"--server", "127.0.0.1:" + std::to_string(port_)});
        return rivetctl(args, input, env);
    }
};

TEST_F(CliTest, HelpDescribesCommandsOptionsAndExitCodes) {
    const Outcome help = rivetctl({"--help"});
    EXPECT_EQ(help.code, cli::kExitOk);
    EXPECT_THAT(help.out, HasSubstr("topic create NAME"));
    EXPECT_THAT(help.out, HasSubstr("group reset GROUP"));
    EXPECT_THAT(help.out, HasSubstr("--token-file PATH"));
    EXPECT_THAT(help.out, HasSubstr("6  outcome unknown"));
    EXPECT_THAT(help.err, IsEmpty());
    const Outcome command = rivetctl({"topic", "create", "--help"});
    EXPECT_EQ(command.code, cli::kExitOk);
    EXPECT_THAT(command.out, HasSubstr("--partitions N"));
    EXPECT_THAT(command.out, HasSubstr("Examples:\n  rivetctl topic create"));
    EXPECT_EQ(rivetctl({"help", "consume"}).out, rivetctl({"consume", "--help"}).out);
    const Outcome version = rivetctl({"--version"});
    EXPECT_EQ(version.code, cli::kExitOk);
    EXPECT_THAT(version.out, HasSubstr("rivetctl 0.1.0"));
    const Outcome nothing = rivetctl({});
    EXPECT_EQ(nothing.code, cli::kExitUsage);
    EXPECT_THAT(nothing.out, IsEmpty());
    EXPECT_THAT(nothing.err, HasSubstr("usage: rivetctl"));
}

TEST_F(CliTest, RejectsMalformedCommandLinesWithExitCode2) {
    const std::vector<std::pair<std::vector<std::string>, std::string>> cases{
        {{"frobnicate"}, "unknown command 'frobnicate'"},
        {{"topic"}, "unknown command 'topic'"},
        {{"topic", "list", "--bogus"}, "unknown option --bogus"},
        {{"topic", "create"}, "missing arguments"},
        {{"topic", "describe", "a", "b"}, "unexpected argument 'b'"},
        {{"topic", "create", "t", "--partitions", "many"}, "--partitions must be an integer"},
        {{"topic", "create", "t", "--partitions", "0"}, "at least 1"},
        {{"topic", "create", "t", "--partitions"}, "needs a value"},
        {{"topic", "create", "t", "--durability", "eventually"}, "fsync or os-buffered"},
        {{"topic", "alter", "t"}, "name a setting to change"},
        {{"--timeout", "soon", "status"}, "--timeout"},
        {{"--server", "host:99999", "status"}, "not a port"},
        {{"consume", "t", "--from", "yesterday"}, "earliest, latest, offset:N or time:T"},
        {{"consume", "t", "--group", "g", "--from", "offset:3"}, "apply without --group"},
        {{"publish", "t", "--header", "novalue"}, "NAME=VALUE"},
        {{"group", "reset", "g", "--topic", "t"}, "--to POSITION"},
    };
    for (const auto& [args, expected] : cases) {
        // Nothing listens here: each must fail before connecting.
        std::vector<std::string> line = args;
        if (std::ranges::find(args, std::string("--server")) == args.end()) {
            line.insert(line.begin(), {"--server", "127.0.0.1:" + std::to_string(unused_port())});
        }
        const Outcome o = rivetctl(line);
        EXPECT_EQ(o.code, cli::kExitUsage) << args.front() << ": " << o.err;
        EXPECT_THAT(o.err, HasSubstr(expected)) << args.front();
        EXPECT_THAT(o.out, IsEmpty());
    }
    // With --json, the error is a JSON object on standard error.
    const Outcome json = rivetctl({"--json", "topic", "create"});
    EXPECT_EQ(json.code, cli::kExitUsage);
    const JsonValue error = json_of(json.err)["error"];
    EXPECT_EQ(error["code"].text, "usage");
    EXPECT_EQ(error["exit_code"].u64(), 2U);
    EXPECT_THAT(error["message"].text, HasSubstr("missing arguments"));
}

TEST_F(CliTest, RefusesATokenOnTheCommandLineWithoutEchoingIt) {
    const Outcome o = ctl({"--token", "rvt_supersecret", "status"});
    EXPECT_EQ(o.code, cli::kExitUsage);
    EXPECT_THAT(o.err, HasSubstr("--token-file"));
    EXPECT_THAT(o.err + o.out, Not(HasSubstr("supersecret")));
    const Outcome missing = ctl({"--token-file", (tmp_ / "absent").string(), "status"});
    EXPECT_EQ(missing.code, cli::kExitUsage);
    EXPECT_THAT(missing.err, HasSubstr("cannot read token file"));
}

TEST_F(CliTest, ReportsAnUnreachableServerAndATimeout) {
    const Outcome refused = rivetctl(
        {"--server", "127.0.0.1:" + std::to_string(unused_port()), "--timeout", "300ms", "status"});
    EXPECT_EQ(refused.code, cli::kExitUnreachable);
    EXPECT_THAT(refused.err, HasSubstr("cannot reach the server at 127.0.0.1:"));
    EXPECT_THAT(refused.err, HasSubstr("refused"));
    EXPECT_THAT(refused.out, IsEmpty());

    asio::io_context io;
    asio::ip::tcp::acceptor silent(io, {asio::ip::make_address("127.0.0.1"), 0});
    const Outcome timed_out =
        rivetctl({"--server", "127.0.0.1:" + std::to_string(silent.local_endpoint().port()),
                  "--timeout", "300ms", "topic", "list"});
    EXPECT_EQ(timed_out.code, cli::kExitTimedOut);
    EXPECT_THAT(timed_out.err, HasSubstr("timed out after 300ms"));
}

TEST_F(CliTest, AdministersTopicsEndToEnd) {
    const Outcome created =
        ctl({"topic", "create", "orders", "--partitions", "3", "--retention", "2d"});
    ASSERT_EQ(created.code, cli::kExitOk) << created.err;
    EXPECT_THAT(created.out, HasSubstr("retention        2d"));
    EXPECT_THAT(created.out, HasSubstr("partitions       3"));
    EXPECT_EQ(ctl({"topic", "create", "orders"}).code, cli::kExitFailed);  // already_exists
    ASSERT_EQ(ctl({"topic", "create", "audit"}).code, cli::kExitOk);

    const Outcome listed = ctl({"topic", "list", "--prefix", "ord"});
    ASSERT_EQ(listed.code, cli::kExitOk);
    EXPECT_THAT(listed.out, HasSubstr("orders"));
    EXPECT_THAT(listed.out, Not(HasSubstr("audit")));

    const Outcome altered =
        ctl({"topic", "alter", "orders", "--retention", "unlimited", "--max-batch-bytes", "1MiB"});
    ASSERT_EQ(altered.code, cli::kExitOk) << altered.err;
    EXPECT_THAT(altered.out, HasSubstr("retention        unlimited"));
    EXPECT_THAT(altered.out, HasSubstr("max batch bytes  1MiB"));

    // Deleting needs --yes; without it nothing happens.
    const Outcome refused = ctl({"topic", "delete", "orders"});
    EXPECT_EQ(refused.code, cli::kExitUsage);
    EXPECT_THAT(refused.err, HasSubstr("add --yes"));
    EXPECT_EQ(ctl({"topic", "describe", "orders"}).code, cli::kExitOk);
    const Outcome deleted = ctl({"topic", "delete", "orders", "--yes"});
    ASSERT_EQ(deleted.code, cli::kExitOk) << deleted.err;
    EXPECT_EQ(deleted.out, "deleted topic orders\n");
    const Outcome gone = ctl({"topic", "describe", "orders"});
    EXPECT_EQ(gone.code, cli::kExitFailed);
    EXPECT_THAT(gone.err, HasSubstr("unknown_topic"));
}

TEST_F(CliTest, PublishesFromArgumentsAndStandardInputAndConsumes) {
    ASSERT_EQ(ctl({"topic", "create", "events", "--partitions", "2"}).code, cli::kExitOk);
    const Outcome args = ctl({"publish", "events", "one", "two", "--partition", "0", "--header",
                              "source=test", "--key", "k"});
    ASSERT_EQ(args.code, cli::kExitOk) << args.err;
    EXPECT_EQ(lines_of(args.out),
              (std::vector<std::string>{"events/0@0 durable", "events/0@1 durable"}));
    const Outcome piped = ctl({"publish", "events", "--partition", "0"}, "three\nfour\r\nfive\n");
    ASSERT_EQ(piped.code, cli::kExitOk) << piped.err;
    EXPECT_EQ(lines_of(piped.out).size(), 3U);
    EXPECT_EQ(ctl({"publish", "events"}, "").code, cli::kExitUsage);  // nothing to publish

    const Outcome all = ctl({"consume", "events", "--partition", "0"});
    ASSERT_EQ(all.code, cli::kExitOk) << all.err;
    EXPECT_EQ(lines_of(all.out), (std::vector<std::string>{
                                     "events/0@0 key=k source=test: one",
                                     "events/0@1 key=k source=test: two",
                                     "events/0@2: three",
                                     "events/0@3: four",
                                     "events/0@4: five",
                                 }));
    EXPECT_THAT(all.err, HasSubstr("consumed 5 messages"));  // diagnostics stay off stdout

    const Outcome some =
        ctl({"consume", "events", "--partition", "0", "--from", "offset:2", "--max", "2"});
    ASSERT_EQ(some.code, cli::kExitOk);
    EXPECT_EQ(lines_of(some.out),
              (std::vector<std::string>{"events/0@2: three", "events/0@3: four"}));
    const Outcome latest = ctl({"consume", "events", "--from", "latest"});
    ASSERT_EQ(latest.code, cli::kExitOk);
    EXPECT_THAT(latest.out, IsEmpty());
    const Outcome future = ctl({"consume", "events", "--from", "time:4102444800000"});  // 2100
    ASSERT_EQ(future.code, cli::kExitOk);
    EXPECT_THAT(future.out, IsEmpty());
    const Outcome beyond = ctl({"consume", "events", "--partition", "0", "--from", "offset:99"});
    EXPECT_EQ(beyond.code, cli::kExitFailed);
    EXPECT_THAT(beyond.err, HasSubstr("offset_out_of_range"));
    EXPECT_EQ(ctl({"consume", "events", "--partition", "7"}).code, cli::kExitFailed);
    EXPECT_EQ(ctl({"consume", "missing"}).code, cli::kExitFailed);
}

TEST_F(CliTest, WaitsForNewRecordsWithWait) {
    ASSERT_EQ(ctl({"topic", "create", "live"}).code, cli::kExitOk);
    std::thread late([this] {
        std::this_thread::sleep_for(milliseconds(300));
        Client client = connect_client(options());
        EXPECT_TRUE(client.publish("live", 0, records_of({"late"})).ok());
    });
    const Outcome waited = ctl({"consume", "live", "--wait", "5s", "--max", "1"});
    late.join();
    ASSERT_EQ(waited.code, cli::kExitOk) << waited.err;
    EXPECT_EQ(waited.out, "live/0@0: late\n");
}

TEST_F(CliTest, ConsumesAsAGroupAndResetsItsPositions) {
    ASSERT_EQ(ctl({"topic", "create", "jobs"}).code, cli::kExitOk);
    ASSERT_EQ(ctl({"publish", "jobs", "a", "b", "c", "d", "e"}).code, cli::kExitOk);
    const Outcome first = ctl({"consume", "jobs", "--group", "workers", "--max", "3"});
    ASSERT_EQ(first.code, cli::kExitOk) << first.err;
    EXPECT_EQ(lines_of(first.out).size(), 3U);

    // Exactly what was printed was committed: the next offset to read is 3.
    const Outcome described = ctl({"--json", "group", "describe", "workers"});
    ASSERT_EQ(described.code, cli::kExitOk) << described.err;
    const JsonValue group = json_of(described.out);
    EXPECT_EQ(group["generation"].u64(), 0U);  // the consumer left
    ASSERT_EQ(group["positions"].items.size(), 1U);
    EXPECT_EQ(group["positions"].items[0]["committed"].u64(), 3U);
    EXPECT_EQ(group["positions"].items[0]["lag"].u64(), 2U);

    const Outcome rest = ctl({"consume", "jobs", "--group", "workers"});
    ASSERT_EQ(rest.code, cli::kExitOk);
    EXPECT_EQ(lines_of(rest.out), (std::vector<std::string>{"jobs/0@3: d", "jobs/0@4: e"}));

    const Outcome unconfirmed =
        ctl({"group", "reset", "workers", "--topic", "jobs", "--to", "earliest"});
    EXPECT_EQ(unconfirmed.code, cli::kExitUsage);
    EXPECT_THAT(unconfirmed.err, HasSubstr("add --yes"));
    const Outcome reset =
        ctl({"group", "reset", "workers", "--topic", "jobs", "--to", "offset:1", "--yes"});
    ASSERT_EQ(reset.code, cli::kExitOk) << reset.err;
    EXPECT_EQ(reset.out, "group workers: jobs/0 now reads from offset 1\n");
    const Outcome again = ctl({"consume", "jobs", "--group", "workers", "--max", "1"});
    EXPECT_EQ(again.out, "jobs/0@1: b\n");

    // A group with a member cannot be reset under it.
    Result<Consumer> member =
        Consumer::create(options(), ConsumerOptions{.group = "workers", .topics = {"jobs"}});
    ASSERT_TRUE(member.ok());
    const Outcome busy =
        ctl({"group", "reset", "workers", "--topic", "jobs", "--to", "earliest", "--yes"});
    EXPECT_NE(busy.code, cli::kExitOk);
    EXPECT_THAT(busy.err, HasSubstr("the group has members"));
    const Outcome live = ctl({"group", "describe", "workers"});
    ASSERT_EQ(live.code, cli::kExitOk);
    EXPECT_THAT(live.out, HasSubstr(member->member_id()));
    EXPECT_EQ(ctl({"group", "describe", "nobody-here"}).code, cli::kExitFailed);  // not_found
}

TEST_F(CliTest, JsonOutputFollowsTheDocumentedSchemas) {
    const Outcome status = ctl({"--json", "status"});
    ASSERT_EQ(status.code, cli::kExitOk);
    const JsonValue s = json_of(status.out);
    EXPECT_EQ(s.keys(), (std::vector<std::string>{"server", "server_version", "incarnation",
                                                  "uptime_ms", "ready", "not_ready_reasons"}));
    EXPECT_TRUE(s["ready"].is(Type::boolean) && s["ready"].boolean);
    EXPECT_TRUE(s["not_ready_reasons"].is(Type::array));

    ASSERT_EQ(ctl({"topic", "create", "shape", "--partitions", "2"}).code, cli::kExitOk);
    const JsonValue t = json_of(ctl({"--json", "topic", "describe", "shape"}).out);
    EXPECT_EQ(t.keys(), (std::vector<std::string>{"name", "topic_id", "config", "partitions"}));
    EXPECT_EQ(t["config"].keys(),
              (std::vector<std::string>{"durability", "retention_ms", "retention_bytes",
                                        "segment_bytes", "segment_ms", "max_batch_bytes"}));
    ASSERT_EQ(t["partitions"].items.size(), 2U);
    EXPECT_EQ(t["partitions"].items[1].keys(),
              (std::vector<std::string>{"partition", "log_start_offset", "high_watermark", "state",
                                        "size_bytes"}));
    EXPECT_EQ(t["partitions"].items[1]["state"].text, "healthy");

    const JsonValue list = json_of(ctl({"--json", "topic", "list"}).out);
    ASSERT_EQ(list["topics"].items.size(), 1U);
    EXPECT_EQ(list["topics"].items[0].keys(),
              (std::vector<std::string>{"name", "topic_id", "partitions"}));

    const std::string binary("bin\x01\xff", 5);
    const JsonValue published =
        json_of(ctl({"--json", "publish", "shape", "--partition", "1", "--key", "k", binary}).out);
    EXPECT_EQ(published.keys(), (std::vector<std::string>{"topic", "records"}));
    ASSERT_EQ(published["records"].items.size(), 1U);
    EXPECT_EQ(published["records"].items[0].keys(),
              (std::vector<std::string>{"partition", "offset", "ack_level"}));
    EXPECT_EQ(published["records"].items[0]["ack_level"].text, "durable");

    const Outcome consumed = ctl({"--json", "consume", "shape"});
    ASSERT_EQ(consumed.code, cli::kExitOk);
    EXPECT_THAT(consumed.err, IsEmpty());  // no prose on stderr in JSON mode
    const std::vector<std::string> lines = lines_of(consumed.out);
    ASSERT_EQ(lines.size(), 1U);  // one object per line
    const JsonValue m = json_of(lines[0]);
    EXPECT_EQ(m.keys(), (std::vector<std::string>{"topic", "partition", "offset", "timestamp_ms",
                                                  "key", "headers", "value"}));
    EXPECT_EQ(m["value"].text, binary);  // bytes survive the escaping
    EXPECT_EQ(m["key"].text, "k");
    EXPECT_GT(m["timestamp_ms"].i64(), 0);

    const JsonValue error = json_of(ctl({"--json", "topic", "describe", "absent"}).err);
    EXPECT_EQ(error["error"].keys(), (std::vector<std::string>{"code", "message", "exit_code"}));
    EXPECT_EQ(error["error"]["code"].text, "unknown_topic");
    EXPECT_EQ(error["error"]["exit_code"].u64(), 1U);
}

TEST_F(CliTest, AuthenticatesFromATokenFileOrTheEnvironmentAndReportsDenials) {
    constexpr std::string_view kAcl = R"(
[admin]
topic_create = "*"
topic_delete = "*"
cluster = "status, list_topics"

[reader]
topic_consume = "*"
cluster = "status"
)";
    secure_server(kAcl, {"admin", "reader"});
    const std::string token_file = (tmp_ / "admin.token").string();
    std::ofstream(token_file) << tokens_.at("admin") << "\n";
    const Outcome created = ctl({"--token-file", token_file, "topic", "create", "secured"});
    ASSERT_EQ(created.code, cli::kExitOk) << created.err;

    const std::map<std::string, std::string> reader_env{{"RIVET_TOKEN", tokens_.at("reader")}};
    EXPECT_EQ(ctl({"status"}, "", reader_env).code, cli::kExitOk);
    const Outcome denied = ctl({"topic", "delete", "secured", "--yes"}, "", reader_env);
    EXPECT_EQ(denied.code, cli::kExitDenied);
    EXPECT_THAT(denied.err, HasSubstr("not permitted"));

    const Outcome anonymous = ctl({"topic", "list"});
    EXPECT_EQ(anonymous.code, cli::kExitDenied);
    EXPECT_THAT(anonymous.err, HasSubstr("not authenticated"));
    const Outcome forged = ctl({"status"}, "", {{"RIVET_TOKEN", "rvt_forged-token-value"}});
    EXPECT_EQ(forged.code, cli::kExitDenied);
    for (const Outcome* o : {&created, &denied, &forged}) {
        EXPECT_THAT(o->out + o->err, Not(HasSubstr(tokens_.at("admin"))));
        EXPECT_THAT(o->out + o->err, Not(HasSubstr(tokens_.at("reader"))));
        EXPECT_THAT(o->out + o->err, Not(HasSubstr("forged-token-value")));
    }
}

TEST_F(CliTest, ConnectsWithTls) {
    const TestPki pki = make_test_pki(tmp_.path(), "rivet");
    auto context =
        security::make_server_tls_context(pki.server_certificate.string(), pki.server_key.string());
    ASSERT_TRUE(context.ok());
    const std::unique_ptr<asio::ssl::context> tls = std::move(context).value();
    server_->stop();
    server_.reset();
    start_server(sdk_server_config(), {.tls = tls.get()});
    port_ = server_->port();
    const Outcome verified =
        ctl({"--ca-file", pki.ca_certificate.string(), "--server-name", "localhost", "status"});
    EXPECT_EQ(verified.code, cli::kExitOk) << verified.err;
    const TestPki other = make_test_pki(tmp_.path(), "other");
    const Outcome untrusted = ctl({"--ca-file", other.ca_certificate.string(), "status"});
    EXPECT_EQ(untrusted.code, cli::kExitDenied);
    EXPECT_THAT(untrusted.err, HasSubstr("certificate verify failed"));
    server_->stop();  // before the TLS context goes away
    server_.reset();
}

}  // namespace
}  // namespace rivet::test

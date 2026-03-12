#include "cli/cli.hpp"

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <deque>
#include <exception>
#include <format>
#include <fstream>
#include <future>
#include <istream>
#include <limits>
#include <map>
#include <ostream>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include <rivet/client.hpp>
#include <rivet/consumer.hpp>
#include <rivet/producer.hpp>

#include "base/try.hpp"
#include "cli/arguments.hpp"
#include "cli/output.hpp"

#ifndef RIVET_VERSION
#error "RIVET_VERSION must be defined by the build"
#endif

namespace rivet::cli {
namespace {

using std::chrono::milliseconds;
using Kind = OptionSpec::Kind;
using Clock = std::chrono::steady_clock;

constexpr std::string_view kDefaultServer = "127.0.0.1:7480";
constexpr milliseconds kDefaultTimeout{10'000};
constexpr std::size_t kMaxTokenFileBytes = 4096;
// A published line becomes one record value; rivetd's default limit.
constexpr std::size_t kMaxLineBytes = 1U << 20U;
// Acknowledgements awaited at once while publishing from standard input.
constexpr std::size_t kMaxPendingAcks = 10'000;
constexpr std::uint32_t kFetchBytes = 1U << 20U;
constexpr milliseconds kPollSlice{500};

const std::vector<OptionSpec>& global_options() {
    static const std::vector<OptionSpec> options{
        {"--server", Kind::value, "HOST:PORT",
         "the server (default: $RIVET_SERVER, else 127.0.0.1:7480)"},
        {"--timeout", Kind::value, "DURATION",
         "bound on connecting and on each request, e.g. 500ms, 5s, 2m (default 10s)"},
        {"--token-file", Kind::value, "PATH",
         "authenticate with the token in PATH (default: $RIVET_TOKEN)"},
        {"--token", Kind::value, "TOKEN", ""},  // refused: a token on the command line leaks
        {"--tls", Kind::flag, "", "connect with TLS (implied by --ca-file and --server-name)"},
        {"--ca-file", Kind::value, "PATH", "trust the CAs in PATH for TLS (default: system store)"},
        {"--server-name", Kind::value, "NAME",
         "the name the server's certificate must match (default: the host)"},
        {"--json", Kind::flag, "", "write results and errors as JSON"},
        {"--help", Kind::flag, "", "show help"},
        {"--version", Kind::flag, "", "show the version"},
    };
    return options;
}

struct Command;

struct Context {
    Io& io;
    const Command* command = nullptr;  // the command running, for usage messages
    bool json = false;
    ClientOptions client{};
    milliseconds timeout = kDefaultTimeout;
    std::string server{};
    std::optional<std::string> token{};  // only to scrub it from messages
};

using Handler = int (*)(Context&, const Arguments&);

struct Command {
    std::string_view path;
    std::string_view arguments;
    std::size_t min_positionals = 0;
    std::size_t max_positionals = 0;
    std::vector<OptionSpec> options;
    std::string_view summary;
    std::string_view details;
    Handler run = nullptr;
};

const std::vector<Command>& commands();

// ---- Errors ----

std::string redact(const Context& ctx, std::string message) {
    if (ctx.token && !ctx.token->empty()) {
        for (std::size_t at = message.find(*ctx.token); at != std::string::npos;
             at = message.find(*ctx.token, at)) {
            message.replace(at, ctx.token->size(), "[redacted]");
        }
    }
    return message;
}

int fail(Context& ctx, const Error& error, std::string_view what) {
    const ExitCode code = exit_code_for(error.code());
    std::string message;
    switch (code) {
        case kExitTimedOut:
            message =
                std::format("{}: timed out after {} ({}): {}", what,
                            format_duration_ms(ctx.timeout.count()), ctx.server, error.message());
            break;
        case kExitUnreachable:
            message = std::format("{}: cannot reach the server at {}: {}", what, ctx.server,
                                  error.to_string());
            break;
        case kExitDenied:
            message = std::format(
                "{}: {}: {}", what,
                error.code() == ErrorCode::unauthenticated ? "not authenticated" : "not permitted",
                error.message());
            break;
        case kExitOutcomeUnknown:
            message = std::format(
                "{}: no answer arrived, so it may or may not have been applied; check before "
                "retrying ({})",
                what, error.message());
            break;
        default:
            message = std::format("{}: {}", what, error.to_string());
            break;
    }
    write_error(ctx.io.err, to_string(error.code()), redact(ctx, std::move(message)), code,
                ctx.json);
    return code;
}

int usage_error(Context& ctx, std::string_view message) {
    const Command* command = ctx.command;
    write_error(ctx.io.err, "usage", message, kExitUsage, ctx.json);
    if (!ctx.json) {
        if (command != nullptr) {
            ctx.io.err << "usage: rivetctl " << command->path << ' ' << command->arguments
                       << "\nrun 'rivetctl " << command->path << " --help' for details\n";
        } else {
            ctx.io.err << "run 'rivetctl --help' for the commands\n";
        }
    }
    return kExitUsage;
}

// ---- Help ----

void write_options(std::ostream& out, const std::vector<OptionSpec>& options) {
    std::size_t width = 0;
    const auto label = [](const OptionSpec& o) {
        std::string text(o.name);
        if (!o.value_name.empty()) {
            text += ' ';
            text += o.value_name;
        }
        return text;
    };
    for (const OptionSpec& o : options) {
        width = std::max(width, label(o).size());
    }
    for (const OptionSpec& o : options) {
        if (o.help.empty()) {
            continue;  // not offered
        }
        const std::string text = label(o);
        out << "  " << text << std::string(width - text.size() + 2, ' ') << o.help << '\n';
    }
}

void write_overview(std::ostream& out) {
    out << "usage: rivetctl [OPTIONS] COMMAND [ARGUMENTS]\n\n"
           "The command-line client for a running rivetd. Results go to standard output,\n"
           "diagnostics to standard error.\n\nCommands:\n";
    std::size_t width = 0;
    for (const Command& c : commands()) {
        width = std::max(width, c.path.size() + 1 + c.arguments.size());
    }
    for (const Command& c : commands()) {
        const std::string head = std::string(c.path) + ' ' + std::string(c.arguments);
        out << "  " << head << std::string(width - head.size() + 2, ' ') << c.summary << '\n';
    }
    out << "\nOptions for every command:\n";
    write_options(out, global_options());
    out << "\nExit codes:\n"
           "  0  success\n"
           "  1  the server refused the request (unknown topic, invalid value, ...)\n"
           "  2  usage error, or a destructive command without --yes\n"
           "  3  cannot reach the server (refused, unreachable, TLS or protocol failure)\n"
           "  4  timed out (--timeout passed before an answer)\n"
           "  5  not authenticated, or not permitted\n"
           "  6  outcome unknown: sent, but no answer arrived\n"
           "\nEnvironment: RIVET_SERVER (default server), RIVET_TOKEN (token, if no\n"
           "--token-file).\n\nRun 'rivetctl COMMAND --help' for a command's options and "
           "examples.\n";
}

void write_command_help(std::ostream& out, const Command& c) {
    std::string sentence(c.summary);
    if (!sentence.empty()) {
        sentence[0] = static_cast<char>(std::toupper(static_cast<unsigned char>(sentence[0])));
    }
    out << "usage: rivetctl " << c.path << ' ' << c.arguments << "\n\n" << sentence << ".\n";
    if (!c.details.empty()) {
        out << '\n' << c.details;
    }
    if (!c.options.empty()) {
        out << "\nOptions:\n";
        write_options(out, c.options);
    }
    out << "\nRun 'rivetctl --help' for the options every command takes and the exit codes.\n";
}

// ---- Connecting ----

Result<std::string> read_token_file(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return make_error(ErrorCode::invalid_argument, "cannot read token file {}: {}", path,
                          std::error_code(errno, std::generic_category()).message());
    }
    std::string text(kMaxTokenFileBytes + 1, '\0');
    in.read(text.data(), static_cast<std::streamsize>(text.size()));
    text.resize(static_cast<std::size_t>(in.gcount()));
    if (text.size() > kMaxTokenFileBytes) {
        return make_error(ErrorCode::invalid_argument, "token file {} is larger than {} bytes",
                          path, kMaxTokenFileBytes);
    }
    // The first line, without surrounding blanks; the contents never appear
    // in a message.
    text = text.substr(0, text.find('\n'));
    const auto first = text.find_first_not_of(" \t\r");
    const auto last = text.find_last_not_of(" \t\r");
    if (first == std::string::npos) {
        return make_error(ErrorCode::invalid_argument, "token file {} holds no token", path);
    }
    return text.substr(first, last - first + 1);
}

Status configure(Context& ctx, const Arguments& a) {
    if (a.value("--token")) {
        return Error(ErrorCode::invalid_argument,
                     "--token is not accepted: a token on the command line is visible to other "
                     "users; use --token-file PATH or RIVET_TOKEN");
    }
    std::string server(kDefaultServer);
    if (const auto flag = a.value("--server")) {
        server = *flag;
    } else if (const auto env = ctx.io.getenv("RIVET_SERVER"); env && !env->empty()) {
        server = *env;
    }
    RIVET_ASSIGN_OR_RETURN(const ServerAddress address, parse_server(server));
    ctx.server = server;
    if (const auto timeout = a.value("--timeout")) {
        RIVET_ASSIGN_OR_RETURN(ctx.timeout, parse_positive_duration("--timeout", *timeout));
    }
    if (const auto file = a.value("--token-file")) {
        RIVET_ASSIGN_OR_RETURN(std::string token, read_token_file(*file));
        ctx.token = std::move(token);
    } else if (const auto env = ctx.io.getenv("RIVET_TOKEN"); env && !env->empty()) {
        ctx.token = *env;
    }
    ctx.json = a.has("--json");
    ClientOptions& o = ctx.client;
    o.host = address.host;
    o.port = address.port;
    o.client_name = "rivetctl";
    o.token = ctx.token;
    o.connect_timeout = ctx.timeout;
    o.request_timeout = ctx.timeout;
    const auto ca_file = a.value("--ca-file");
    const auto server_name = a.value("--server-name");
    o.tls.enabled = a.has("--tls") || ca_file || server_name;
    o.tls.ca_file = ca_file.value_or("");
    o.tls.server_name = server_name.value_or("");
    return {};
}

Result<Client> connect(Context& ctx) {
    return Client::connect(ctx.client);
}

// ---- Topic settings ----

Result<TopicSettings> topic_settings(const Arguments& a, bool creating) {
    TopicSettings s;
    if (const auto v = a.value("--durability")) {
        if (*v == "fsync") {
            s.durability = Durability::fsync;
        } else if (*v == "os-buffered") {
            s.durability = Durability::os_buffered;
        } else {
            return make_error(ErrorCode::invalid_argument,
                              "--durability must be fsync or os-buffered, not '{}'", *v);
        }
    }
    if (const auto v = a.value("--retention")) {
        RIVET_ASSIGN_OR_RETURN(s.retention_ms, parse_retention(*v));
    }
    if (const auto v = a.value("--retention-bytes")) {
        RIVET_ASSIGN_OR_RETURN(s.retention_bytes, parse_retention_bytes(*v));
    }
    if (const auto v = a.value("--segment-bytes")) {
        RIVET_ASSIGN_OR_RETURN(s.segment_bytes, parse_size_value("--segment-bytes", *v));
    }
    if (const auto v = a.value("--segment-age")) {
        RIVET_ASSIGN_OR_RETURN(const milliseconds age,
                               parse_positive_duration("--segment-age", *v));
        s.segment_ms = age.count();
    }
    if (const auto v = a.value("--max-batch-bytes")) {
        RIVET_ASSIGN_OR_RETURN(const std::uint64_t bytes,
                               parse_size_value("--max-batch-bytes", *v));
        if (bytes == 0 || bytes > std::numeric_limits<std::uint32_t>::max()) {
            return make_error(ErrorCode::invalid_argument, "--max-batch-bytes is out of range");
        }
        s.max_batch_bytes = static_cast<std::uint32_t>(bytes);
    }
    if (!creating && s == TopicSettings{}) {
        return Error(ErrorCode::invalid_argument,
                     "name a setting to change: --retention, --retention-bytes, --segment-age or "
                     "--max-batch-bytes");
    }
    return s;
}

// ---- Commands ----

int cmd_status(Context& ctx, const Arguments& /*a*/) {
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "status");
    }
    const Result<ServerStatus> status = client->server_status();
    if (!status) {
        return fail(ctx, status.error(), "status");
    }
    write_status(ctx.io.out, *status, ctx.server, ctx.json);
    return status->ready ? kExitOk : kExitFailed;
}

int cmd_topic_create(Context& ctx, const Arguments& a) {
    const std::string& name = a.positionals.at(0);
    std::uint32_t partitions = 1;
    if (const auto v = a.value("--partitions")) {
        const Result<std::uint64_t> n = parse_count("--partitions", *v, 1024);
        if (!n || *n == 0) {
            return usage_error(ctx, n ? "--partitions must be at least 1" : n.error().message());
        }
        partitions = static_cast<std::uint32_t>(*n);
    }
    const Result<TopicSettings> settings = topic_settings(a, true);
    if (!settings) {
        return usage_error(ctx, settings.error().message());
    }
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "topic create");
    }
    const Result<TopicInfo> created = client->create_topic(name, partitions, *settings);
    if (!created) {
        return fail(ctx, created.error(), "topic create " + name);
    }
    write_topic(ctx.io.out, *created, ctx.json);
    return kExitOk;
}

int cmd_topic_describe(Context& ctx, const Arguments& a) {
    const std::string& name = a.positionals.at(0);
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "topic describe");
    }
    const Result<TopicInfo> topic = client->describe_topic(name);
    if (!topic) {
        return fail(ctx, topic.error(), "topic describe " + name);
    }
    write_topic(ctx.io.out, *topic, ctx.json);
    return kExitOk;
}

int cmd_topic_list(Context& ctx, const Arguments& a) {
    const std::string prefix = a.value("--prefix").value_or("");
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "topic list");
    }
    std::vector<TopicSummary> topics;
    std::string after;
    for (;;) {
        Result<TopicPage> page = client->list_topics(prefix, after);
        if (!page) {
            return fail(ctx, page.error(), "topic list");
        }
        for (TopicSummary& t : page->topics) {
            topics.push_back(std::move(t));
        }
        if (!page->more || topics.empty()) {
            break;
        }
        after = topics.back().name;
    }
    write_topic_list(ctx.io.out, topics, ctx.json);
    return kExitOk;
}

int cmd_topic_delete(Context& ctx, const Arguments& a) {
    const std::string& name = a.positionals.at(0);
    if (!a.has("--yes")) {
        return usage_error(ctx, "topic delete removes topic '" + escape_text(name)
                                    + "' and every record in it; add --yes to confirm");
    }
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "topic delete");
    }
    if (const Status deleted = client->delete_topic(name); !deleted) {
        return fail(ctx, deleted.error(), "topic delete " + name);
    }
    write_deleted_topic(ctx.io.out, name, ctx.json);
    return kExitOk;
}

int cmd_topic_alter(Context& ctx, const Arguments& a) {
    const std::string& name = a.positionals.at(0);
    const Result<TopicSettings> settings = topic_settings(a, false);
    if (!settings) {
        return usage_error(ctx, settings.error().message());
    }
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "topic alter");
    }
    const Result<TopicInfo> altered = client->alter_topic_config(name, *settings);
    if (!altered) {
        return fail(ctx, altered.error(), "topic alter " + name);
    }
    write_topic(ctx.io.out, *altered, ctx.json);
    return kExitOk;
}

int cmd_publish(Context& ctx, const Arguments& a) {
    const std::string& topic = a.positionals.at(0);
    std::optional<std::uint32_t> partition;
    if (const auto v = a.value("--partition")) {
        const Result<std::uint64_t> n =
            parse_count("--partition", *v, std::numeric_limits<std::uint32_t>::max());
        if (!n) {
            return usage_error(ctx, n.error().message());
        }
        partition = static_cast<std::uint32_t>(*n);
    }
    std::vector<Header> headers;
    for (const std::string& h : a.all("--header")) {
        Result<std::pair<std::string, std::string>> header = parse_header(h);
        if (!header) {
            return usage_error(ctx, header.error().message());
        }
        headers.push_back(Header{.name = header->first, .value = header->second});
    }
    const std::optional<std::string> key = a.value("--key");

    Result<Producer> producer =
        Producer::create(ctx.client, ProducerOptions{.linger = milliseconds(5),
                                                     .max_block = ctx.timeout,
                                                     .delivery_timeout = ctx.timeout,
                                                     .idempotent = true});
    if (!producer) {
        return fail(ctx, producer.error(), "publish");
    }
    std::deque<std::future<Result<RecordMetadata>>> pending;
    std::vector<RecordMetadata> published;
    Status first_failure;
    const auto collect = [&](std::future<Result<RecordMetadata>>& ack) {
        Result<RecordMetadata> stored = ack.get();
        if (stored) {
            published.push_back(std::move(stored).value());
        } else if (first_failure.ok()) {
            first_failure = std::move(stored).error();
        }
    };
    const auto send = [&](std::string value) {
        Record record{.key = key, .value = std::move(value), .headers = headers};
        pending.push_back(partition ? producer->send(topic, *partition, std::move(record))
                                    : producer->send(topic, std::move(record)));
        if (pending.size() > kMaxPendingAcks) {
            collect(pending.front());
            pending.pop_front();
        }
    };
    std::size_t sent = 0;
    if (a.positionals.size() > 1) {
        for (std::size_t i = 1; i < a.positionals.size(); ++i) {
            send(a.positionals[i]);
            ++sent;
        }
    } else {
        std::string line;
        while (std::getline(ctx.io.in, line)) {
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }
            if (line.size() > kMaxLineBytes) {
                producer->close(ctx.timeout);
                return usage_error(ctx, std::format("input line {} is longer than {} bytes",
                                                    sent + 1, kMaxLineBytes));
            }
            send(std::move(line));
            line.clear();
            ++sent;
        }
    }
    if (sent == 0) {
        return usage_error(ctx,
                           "nothing to publish: give values as arguments or lines on standard "
                           "input");
    }
    (void)producer->flush(ctx.timeout);
    for (auto& ack : pending) {
        collect(ack);
    }
    producer->close(ctx.timeout);
    write_published(ctx.io.out, topic, published, ctx.json);
    if (!first_failure.ok()) {
        return fail(ctx, first_failure.error(),
                    std::format("publish to {} ({} of {} records failed)", topic,
                                sent - published.size(), sent));
    }
    return kExitOk;
}

struct ConsumeLimits {
    std::optional<std::uint64_t> max;
    milliseconds wait{0};
};

Result<ConsumeLimits> consume_limits(const Arguments& a) {
    ConsumeLimits limits;
    if (const auto v = a.value("--max")) {
        RIVET_ASSIGN_OR_RETURN(limits.max,
                               parse_count("--max", *v, std::numeric_limits<std::uint64_t>::max()));
    }
    if (const auto v = a.value("--wait")) {
        RIVET_ASSIGN_OR_RETURN(limits.wait, parse_positive_duration("--wait", *v));
    }
    return limits;
}

// The offset `spec` designates in a partition described by `p`.
Result<std::uint64_t> resolve_start(Client& client, const std::string& topic,
                                    const PartitionInfo& p, const StartSpec& spec) {
    switch (spec.kind) {
        case StartSpec::Kind::earliest:
            return p.log_start_offset;
        case StartSpec::Kind::latest:
            return p.high_watermark;
        case StartSpec::Kind::offset:
            return spec.offset;
        case StartSpec::Kind::time: {
            RIVET_ASSIGN_OR_RETURN(
                const PartitionOffsets offsets,
                client.list_offsets(topic, p.index, OffsetQuery::at_timestamp(spec.time_ms)));
            // No record at or after the time: start at the end.
            return offsets.offset.value_or(offsets.high_watermark);
        }
    }
    return p.log_start_offset;
}

int consume_partitions(Context& ctx, const Arguments& a, const ConsumeLimits& limits,
                       const StartSpec& from) {
    const std::string& topic = a.positionals.at(0);
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "consume");
    }
    const Result<TopicInfo> info = client->describe_topic(topic);
    if (!info) {
        return fail(ctx, info.error(), "consume " + topic);
    }
    std::vector<std::uint32_t> partitions;
    if (const auto v = a.value("--partition")) {
        const Result<std::uint64_t> n =
            parse_count("--partition", *v, std::numeric_limits<std::uint32_t>::max());
        if (!n) {
            return usage_error(ctx, n.error().message());
        }
        if (*n >= info->partitions.size()) {
            return fail(ctx,
                        make_error(ErrorCode::unknown_partition, "topic {} has {} partitions",
                                   topic, info->partitions.size()),
                        "consume " + topic);
        }
        partitions.push_back(static_cast<std::uint32_t>(*n));
    } else {
        for (const PartitionInfo& p : info->partitions) {
            partitions.push_back(p.index);
        }
    }
    // Read up to the end of each partition as it is now.
    std::map<std::uint32_t, std::uint64_t> position;
    std::map<std::uint32_t, std::uint64_t> end;
    for (const std::uint32_t p : partitions) {
        const PartitionInfo& part = info->partitions[p];
        Result<std::uint64_t> start = resolve_start(*client, topic, part, from);
        if (!start) {
            return fail(ctx, start.error(), "consume " + topic);
        }
        if (*start < part.log_start_offset || *start > part.high_watermark) {
            // What a fetch would answer; said up front, since nothing is
            // fetched from a position past the end.
            return fail(ctx,
                        make_error(ErrorCode::offset_out_of_range,
                                   "offset {} is outside partition {}'s log [{}, {}]", *start, p,
                                   part.log_start_offset, part.high_watermark),
                        "consume " + topic);
        }
        position[p] = *start;
        end[p] = part.high_watermark;
    }
    std::uint64_t printed = 0;
    const auto full = [&] { return limits.max && printed >= *limits.max; };
    const auto read_once = [&](std::uint32_t p, milliseconds max_wait) -> Status {
        RIVET_ASSIGN_OR_RETURN(
            FetchResult fetched,
            client->fetch(topic, p, position[p],
                          FetchOptions{.max_bytes = kFetchBytes, .max_wait = max_wait}));
        for (const Message& m : fetched.messages) {
            if (full()) {
                break;
            }
            write_message(ctx.io.out, m, ctx.json);
            ++printed;
            position[p] = m.offset + 1;
        }
        return {};
    };
    for (bool progress = true; progress && !full();) {
        progress = false;
        for (const std::uint32_t p : partitions) {
            if (position[p] >= end[p] || full()) {
                continue;
            }
            if (const Status read = read_once(p, milliseconds(0)); !read) {
                return fail(ctx, read.error(), std::format("consume {} partition {}", topic, p));
            }
            progress = true;
        }
    }
    // Caught up; with --wait, keep reading new records until it passes.
    const auto wait_until = Clock::now() + limits.wait;
    while (limits.wait.count() > 0 && !full() && Clock::now() < wait_until) {
        for (const std::uint32_t p : partitions) {
            const auto left = std::chrono::duration_cast<milliseconds>(wait_until - Clock::now());
            if (left <= milliseconds(0) || full()) {
                break;
            }
            const milliseconds slice =
                std::min(left, kPollSlice / static_cast<int>(partitions.size()));
            if (const Status read = read_once(p, std::max(slice, milliseconds(1))); !read) {
                return fail(ctx, read.error(), std::format("consume {} partition {}", topic, p));
            }
        }
    }
    ctx.io.out.flush();
    if (!ctx.json) {
        ctx.io.err << "rivetctl: consumed " << printed << " messages\n";
    }
    return kExitOk;
}

int consume_group(Context& ctx, const Arguments& a, const ConsumeLimits& limits,
                  const StartSpec& from, const std::string& group) {
    const std::string& topic = a.positionals.at(0);
    if (from.kind == StartSpec::Kind::offset || from.kind == StartSpec::Kind::time) {
        return usage_error(ctx,
                           "--from offset:N and time:T apply without --group; a group starts at "
                           "its committed positions (use 'group reset' to move them)");
    }
    if (a.value("--partition")) {
        return usage_error(ctx,
                           "--partition cannot be used with --group: the group assigns "
                           "partitions");
    }
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "consume");
    }
    const Result<TopicInfo> info = client->describe_topic(topic);
    if (!info) {
        return fail(ctx, info.error(), "consume " + topic);
    }
    Result<Consumer> consumer = Consumer::create(
        ctx.client,
        ConsumerOptions{.group = group,
                        .topics = {topic},
                        .session_timeout = std::max(ctx.timeout, milliseconds(1'000)),
                        .heartbeat_interval = milliseconds(300),
                        .reset = from.kind == StartSpec::Kind::latest ? OffsetReset::latest
                                                                      : OffsetReset::earliest});
    if (!consumer) {
        return fail(ctx, consumer.error(), std::format("consume {} as group {}", topic, group));
    }
    const auto caught_up = [&] {
        for (const TopicPartition& tp : consumer->assignment()) {
            const std::optional<std::uint64_t> at = consumer->position(tp);
            if (!at || *at < info->partitions.at(tp.partition).high_watermark) {
                return false;
            }
        }
        return true;
    };
    std::uint64_t printed = 0;
    const auto full = [&] { return limits.max && printed >= *limits.max; };
    std::optional<Clock::time_point> wait_until;
    for (;;) {
        if (full()) {
            break;
        }
        if (caught_up()) {
            if (!wait_until) {
                wait_until = Clock::now() + limits.wait;
            }
            if (Clock::now() >= *wait_until) {
                break;
            }
        }
        Result<std::vector<Message>> batch = consumer->poll(kPollSlice);
        if (!batch) {
            const int code =
                fail(ctx, batch.error(), std::format("consume {} as group {}", topic, group));
            (void)consumer->close();
            return code;
        }
        // Commit exactly what was printed: the next offset to read.
        std::map<std::uint32_t, std::uint64_t> next;
        for (const Message& m : *batch) {
            if (full()) {
                break;
            }
            write_message(ctx.io.out, m, ctx.json);
            ++printed;
            next[m.partition] = m.offset + 1;
        }
        if (!next.empty()) {
            std::vector<OffsetCommit> commits;
            commits.reserve(next.size());
            for (const auto& [partition, offset] : next) {
                commits.push_back(
                    OffsetCommit{.topic = topic, .partition = partition, .offset = offset});
            }
            if (const Status committed = consumer->commit(commits); !committed) {
                ctx.io.err << "rivetctl: warning: "
                           << redact(ctx, "commit failed, records may be read again: "
                                              + committed.error().to_string())
                           << '\n';
            }
        }
    }
    ctx.io.out.flush();
    const Status left = consumer->close();
    if (!ctx.json) {
        ctx.io.err << "rivetctl: consumed " << printed << " messages as group " << group << '\n';
    }
    (void)left;  // leaving is best effort: the lease expires anyway
    return kExitOk;
}

int cmd_consume(Context& ctx, const Arguments& a) {
    const Result<ConsumeLimits> limits = consume_limits(a);
    if (!limits) {
        return usage_error(ctx, limits.error().message());
    }
    const Result<StartSpec> from = parse_start("--from", a.value("--from").value_or("earliest"));
    if (!from) {
        return usage_error(ctx, from.error().message());
    }
    if (const auto group = a.value("--group")) {
        return consume_group(ctx, a, *limits, *from, *group);
    }
    return consume_partitions(ctx, a, *limits, *from);
}

int cmd_group_describe(Context& ctx, const Arguments& a) {
    const std::string& group = a.positionals.at(0);
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "group describe");
    }
    const Result<GroupInfo> info = client->describe_group(group);
    if (!info) {
        return fail(ctx, info.error(), "group describe " + group);
    }
    write_group(ctx.io.out, *info, ctx.json);
    return kExitOk;
}

int cmd_group_reset(Context& ctx, const Arguments& a) {
    const std::string& group = a.positionals.at(0);
    const std::optional<std::string> topic = a.value("--topic");
    const std::optional<std::string> to = a.value("--to");
    if (!topic || !to) {
        return usage_error(ctx, "group reset needs --topic TOPIC and --to POSITION");
    }
    const Result<StartSpec> target = parse_start("--to", *to);
    if (!target) {
        return usage_error(ctx, target.error().message());
    }
    std::optional<std::uint32_t> only;
    if (const auto v = a.value("--partition")) {
        const Result<std::uint64_t> n =
            parse_count("--partition", *v, std::numeric_limits<std::uint32_t>::max());
        if (!n) {
            return usage_error(ctx, n.error().message());
        }
        only = static_cast<std::uint32_t>(*n);
    }
    if (!a.has("--yes")) {
        return usage_error(ctx, "group reset moves the committed positions of group '"
                                    + escape_text(group) + "'; add --yes to confirm");
    }
    Result<Client> client = connect(ctx);
    if (!client) {
        return fail(ctx, client.error(), "group reset");
    }
    const Result<TopicInfo> info = client->describe_topic(*topic);
    if (!info) {
        return fail(ctx, info.error(), "group reset " + group);
    }
    if (only && *only >= info->partitions.size()) {
        return fail(ctx,
                    make_error(ErrorCode::unknown_partition, "topic {} has {} partitions", *topic,
                               info->partitions.size()),
                    "group reset " + group);
    }
    std::vector<OffsetCommit> positions;
    for (const PartitionInfo& p : info->partitions) {
        if (only && p.index != *only) {
            continue;
        }
        Result<std::uint64_t> offset = resolve_start(*client, *topic, p, *target);
        if (!offset) {
            return fail(ctx, offset.error(), "group reset " + group);
        }
        positions.push_back(OffsetCommit{.topic = *topic,
                                         .partition = p.index,
                                         .offset = *offset,
                                         .metadata = "rivetctl group reset"});
    }
    // An empty member id and generation 0: accepted only while the group
    // has no members (consumer-groups.md section 4).
    if (const Status committed = client->commit_offsets(group, "", 0, positions); !committed) {
        const bool live = committed.code() == ErrorCode::fenced
                          || committed.code() == ErrorCode::rebalance_required
                          || committed.code() == ErrorCode::unknown_member;
        return fail(ctx, committed.error(),
                    live ? "group reset " + group + " (the group has members; stop them first)"
                         : "group reset " + group);
    }
    write_reset(ctx.io.out, group, positions, ctx.json);
    return kExitOk;
}

const std::vector<OptionSpec>& topic_setting_options() {
    static const std::vector<OptionSpec> options{
        {"--retention", Kind::value, "DURATION|unlimited", "delete segments older than this"},
        {"--retention-bytes", Kind::value, "SIZE|unlimited",
         "keep each partition below this size, e.g. 10GiB"},
        {"--segment-age", Kind::value, "DURATION", "roll the active segment after this long"},
        {"--max-batch-bytes", Kind::value, "SIZE", "the largest batch accepted, e.g. 4MiB"},
    };
    return options;
}

std::vector<OptionSpec> with(std::vector<OptionSpec> options, const std::vector<OptionSpec>& more) {
    options.insert(options.end(), more.begin(), more.end());
    return options;
}

const std::vector<Command>& commands() {
    static const std::vector<Command> table{
        Command{.path = "status",
                .arguments = "",
                .min_positionals = 0,
                .max_positionals = 0,
                .options = {},
                .summary = "show the server's version and readiness",
                .details = "Exits 1 when the server reports that it is not ready.\n\n"
                           "Examples:\n"
                           "  rivetctl status\n"
                           "  rivetctl --server db1:7480 --json status\n",
                .run = cmd_status},
        Command{
            .path = "topic create",
            .arguments = "NAME [OPTIONS]",
            .min_positionals = 1,
            .max_positionals = 1,
            .options = with({{"--partitions", Kind::value, "N",
                              "number of partitions, fixed for the topic's life (default 1)"},
                             {"--durability", Kind::value, "fsync|os-buffered",
                              "acknowledge once durable, or once written (default: server)"},
                             {"--segment-bytes", Kind::value, "SIZE", "segment size, e.g. 64MiB"}},
                            topic_setting_options()),
            .summary = "create a topic",
            .details = "Settings left out take the server's [topic_defaults].\n\n"
                       "Examples:\n"
                       "  rivetctl topic create orders --partitions 6\n"
                       "  rivetctl topic create clicks --durability os-buffered "
                       "--retention 2d\n",
            .run = cmd_topic_create},
        Command{.path = "topic describe",
                .arguments = "NAME",
                .min_positionals = 1,
                .max_positionals = 1,
                .options = {},
                .summary = "show a topic's settings and partitions",
                .details = "Examples:\n  rivetctl topic describe orders\n"
                           "  rivetctl --json topic describe orders\n",
                .run = cmd_topic_describe},
        Command{
            .path = "topic list",
            .arguments = "[--prefix PREFIX]",
            .min_positionals = 0,
            .max_positionals = 0,
            .options = {{"--prefix", Kind::value, "PREFIX",
                         "only topics whose names start with PREFIX"}},
            .summary = "list topics",
            .details = "Examples:\n  rivetctl topic list\n  rivetctl topic list --prefix orders-\n",
            .run = cmd_topic_list},
        Command{.path = "topic delete",
                .arguments = "NAME --yes",
                .min_positionals = 1,
                .max_positionals = 1,
                .options = {{"--yes", Kind::flag, "", "confirm: the records cannot be recovered"}},
                .summary = "delete a topic and every record in it",
                .details = "Examples:\n  rivetctl topic delete scratch --yes\n",
                .run = cmd_topic_delete},
        Command{.path = "topic alter",
                .arguments = "NAME OPTIONS",
                .min_positionals = 1,
                .max_positionals = 1,
                .options = topic_setting_options(),
                .summary = "change a topic's retention, segment age or batch limit",
                .details = "Durability, segment size and partition count are fixed at creation.\n\n"
                           "Examples:\n"
                           "  rivetctl topic alter orders --retention 30d\n"
                           "  rivetctl topic alter orders --retention-bytes unlimited\n",
                .run = cmd_topic_alter},
        Command{.path = "publish",
                .arguments = "TOPIC [VALUE...] [OPTIONS]",
                .min_positionals = 1,
                .max_positionals = std::numeric_limits<std::size_t>::max(),
                .options = {{"--key", Kind::value, "KEY",
                             "the key of every record; picks the partition"},
                            {"--partition", Kind::value, "N", "publish to partition N"},
                            {"--header", Kind::repeated, "NAME=VALUE",
                             "add a header to every record (repeatable)"}},
                .summary = "publish records, from arguments or from lines on standard input",
                .details =
                    "Each VALUE, or each input line when none is given, becomes one record.\n"
                    "Without --key or --partition, records are spread across partitions. The\n"
                    "publisher is idempotent: a batch whose answer is lost is sent again and\n"
                    "stored once.\n\n"
                    "Examples:\n"
                    "  rivetctl publish orders '{\"id\":1}' '{\"id\":2}'\n"
                    "  rivetctl publish orders --key customer-7 < events.jsonl\n",
                .run = cmd_publish},
        Command{
            .path = "consume",
            .arguments = "TOPIC [OPTIONS]",
            .min_positionals = 1,
            .max_positionals = 1,
            .options = {{"--from", Kind::value, "POSITION",
                         "earliest (default), latest, offset:N or time:T, with T in ms "
                         "since the epoch or YYYY-MM-DDTHH:MM:SSZ"},
                        {"--partition", Kind::value, "N", "read only partition N (default: all)"},
                        {"--max", Kind::value, "N", "stop after N messages"},
                        {"--wait", Kind::value, "DURATION",
                         "after reaching the end, wait this long for new records"},
                        {"--group", Kind::value, "GROUP",
                         "read as a member of GROUP, from its committed positions, "
                         "committing what is printed"}},
            .summary = "print records, up to the end of each partition",
            .details = "Reads up to the end of the log as it was when the command started,\n"
                       "then stops (or waits, with --wait). With --json, prints one JSON\n"
                       "object per line.\n\n"
                       "Examples:\n"
                       "  rivetctl consume orders --max 10\n"
                       "  rivetctl consume orders --partition 2 --from offset:1500\n"
                       "  rivetctl consume orders --from time:2026-11-15T08:00:00Z\n"
                       "  rivetctl consume orders --group auditors --wait 30s\n",
            .run = cmd_consume},
        Command{.path = "group describe",
                .arguments = "GROUP",
                .min_positionals = 1,
                .max_positionals = 1,
                .options = {},
                .summary = "show a group's members, assignment, committed positions and lag",
                .details = "A committed position is the next offset the group will read; lag is\n"
                           "the high watermark minus it.\n\n"
                           "Examples:\n  rivetctl group describe billing\n",
                .run = cmd_group_describe},
        Command{
            .path = "group reset",
            .arguments = "GROUP --topic TOPIC --to POSITION --yes",
            .min_positionals = 1,
            .max_positionals = 1,
            .options = {{"--topic", Kind::value, "TOPIC", "the topic whose positions to set"},
                        {"--to", Kind::value, "POSITION", "earliest, latest, offset:N or time:T"},
                        {"--partition", Kind::value, "N", "only partition N (default: all)"},
                        {"--yes", Kind::flag, "",
                         "confirm: the group will re-read or skip records"}},
            .summary = "set a group's committed positions while it has no members",
            .details = "The server accepts this only while no consumer is in the group.\n\n"
                       "Examples:\n"
                       "  rivetctl group reset billing --topic orders --to earliest --yes\n"
                       "  rivetctl group reset billing --topic orders --partition 0 "
                       "--to offset:42 --yes\n",
            .run = cmd_group_reset},
    };
    return table;
}

// The command named by the first words of `args`: positionals before the
// first option that is not one of the global ones.
const Command* find_command(std::span<const std::string> args, std::size_t& words) {
    std::vector<std::string_view> leading;
    for (std::size_t i = 0; i < args.size() && leading.size() < 2; ++i) {
        const std::string_view arg = args[i];
        if (arg.starts_with("-")) {
            const std::string_view name = arg.substr(0, arg.find('='));
            const auto global = std::ranges::find_if(
                global_options(), [name](const OptionSpec& o) { return o.name == name; });
            if (global == global_options().end()) {
                break;
            }
            if (global->kind != Kind::flag && arg.find('=') == std::string_view::npos) {
                ++i;  // skip the value
            }
            continue;
        }
        leading.push_back(arg);
    }
    for (const std::size_t n : {std::size_t{2}, std::size_t{1}}) {
        if (leading.size() < n) {
            continue;
        }
        std::string path(leading[0]);
        if (n == 2) {
            path += ' ';
            path += leading[1];
        }
        for (const Command& c : commands()) {
            if (c.path == path) {
                words = n;
                return &c;
            }
        }
    }
    return nullptr;
}

int run_command(std::span<const std::string> args, Io& io) {
    Context ctx{.io = io};
    std::size_t words = 0;
    const Command* command = find_command(args, words);
    if (command == nullptr) {
        // Global flags and "help [COMMAND...]" without a command.
        const Result<Arguments> globals = parse_arguments(args, global_options());
        ctx.json = globals && globals->has("--json");
        if (globals && globals->has("--version")) {
            io.out << "rivetctl " << RIVET_VERSION << " (sdk " << sdk_version() << ")\n";
            return kExitOk;
        }
        if (globals && !globals->positionals.empty() && globals->positionals[0] == "help") {
            std::string path;
            for (std::size_t i = 1; i < globals->positionals.size(); ++i) {
                path += (path.empty() ? "" : " ") + globals->positionals[i];
            }
            for (const Command& c : commands()) {
                if (c.path == path) {
                    write_command_help(io.out, c);
                    return kExitOk;
                }
            }
            write_overview(io.out);
            return path.empty() ? kExitOk : kExitUsage;
        }
        if (globals && globals->has("--help") && globals->positionals.empty()) {
            write_overview(io.out);
            return kExitOk;
        }
        if (args.empty()) {
            write_overview(io.err);
            return kExitUsage;
        }
        if (!globals) {
            return usage_error(ctx, globals.error().message());
        }
        std::string named;
        for (const std::string& p : globals->positionals) {
            named += (named.empty() ? "" : " ") + p;
        }
        return usage_error(ctx,
                           named.empty() ? "no command given" : "unknown command '" + named + "'");
    }
    std::vector<OptionSpec> options = global_options();
    options.insert(options.end(), command->options.begin(), command->options.end());
    Result<Arguments> parsed = parse_arguments(args, options);
    ctx.command = command;
    if (!parsed) {
        ctx.json = std::ranges::find(args, std::string("--json")) != args.end();
        return usage_error(ctx, parsed.error().message());
    }
    Arguments& a = *parsed;
    a.positionals.erase(a.positionals.begin(),
                        a.positionals.begin() + static_cast<std::ptrdiff_t>(words));
    ctx.json = a.has("--json");
    if (a.has("--help")) {
        write_command_help(io.out, *command);
        return kExitOk;
    }
    if (a.positionals.size() < command->min_positionals) {
        return usage_error(ctx, "missing arguments");
    }
    if (a.positionals.size() > command->max_positionals) {
        return usage_error(ctx,
                           "unexpected argument '" + a.positionals[command->max_positionals] + "'");
    }
    if (const Status configured = configure(ctx, a); !configured) {
        return usage_error(ctx, configured.error().message());
    }
    return command->run(ctx, a);
}

}  // namespace

ExitCode exit_code_for(ErrorCode code) noexcept {
    switch (code) {
        case ErrorCode::ok:
            return kExitOk;
        case ErrorCode::timed_out:
        case ErrorCode::not_sent:
            return kExitTimedOut;
        case ErrorCode::unavailable:
        case ErrorCode::connection_lost:
        case ErrorCode::protocol_error:
        case ErrorCode::unsupported_version:
            return kExitUnreachable;
        case ErrorCode::unauthenticated:
        case ErrorCode::permission_denied:
            return kExitDenied;
        case ErrorCode::outcome_unknown:
            return kExitOutcomeUnknown;
        default:
            return kExitFailed;
    }
}

int run(std::span<const std::string> args, Io& io) {
    // Requests report failures as values; only allocation failure and
    // programming errors throw, and they must not escape main().
    try {
        return run_command(args, io);
    } catch (const std::exception& e) {
        io.err << "rivetctl: internal error: " << e.what() << '\n';
        return kExitFailed;
    }
}

}  // namespace rivet::cli

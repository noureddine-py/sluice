// rivet-bench: reproducible workloads against rivetd
// (docs/benchmarks/methodology.md).
//
//   rivet-bench WORKLOAD [options]
//
// Exit codes: 0 success, 1 the workload failed, 2 usage error.

#include <charconv>
#include <cstdio>
#include <filesystem>
#include <format>
#include <fstream>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <unistd.h>
#include <vector>

#include "environment.hpp"
#include "operations/json_writer.hpp"
#include "server.hpp"
#include "workloads.hpp"

namespace {

namespace fs = std::filesystem;
namespace b = rivet::bench;

constexpr std::string_view kUsage = R"(usage: rivet-bench WORKLOAD [options]

workloads:
  publish        publish throughput and acknowledgement latency
  fetch          fetch throughput over preloaded partitions
  e2e            producer-to-consumer latency (SDK Producer and Consumer, open loop)
  slow-consumer  a paced consumer and stalled readers: lag, server RSS, outbound bytes
  retention      size retention removing segments while readers fetch
  recovery       rivetd startup after a clean stop or a SIGKILL, on logs of increasing size:
                 time to ready, and the active-segment bytes recovery scanned

target (all but recovery):
  --server HOST:PORT   use a running rivetd; add --server-pid PID and
                       --metrics-port PORT to sample it
  otherwise rivet-bench starts rivetd itself (--rivetd PATH, default the one
  built with it) on --data-dir DIR (default a new directory under $TMPDIR),
  removed afterwards unless --keep-data

timing:   --warmup S (2) --duration S (10) --repetitions N (3) --seed N (1)
output:   --json FILE   raw results; a summary is always printed

publish:  --payload-bytes LIST (100,1000,10000) --batch-records LIST (1,10,100)
          --producers N (1) --in-flight N (1) --partitions N (1)
          --durability fsync|os-buffered (fsync) --model closed|open (closed)
          --rate BATCHES_PER_SECOND (open model)
fetch:    --payload-bytes N (1000) --records N (200000) --partitions N (4)
          --consumers N (4) --fetch-bytes N (1048576)
e2e:      --payload-bytes N (100) --rate RECORDS_PER_SECOND (2000) --partitions N (1)
          --durability D (fsync) --linger-ms N (1)
slow-consumer: --payload-bytes N (1000) --producers N (2)
          --consume-rate RECORDS_PER_SECOND (2000) --fetch-bytes N (65536)
          --stalled-readers N (2) --stalled-requests N (64): connections that
          pipeline 1 MiB fetches and never read (plaintext servers only)
retention: --payload-bytes N (1000) --segment-bytes N (1048576)
          --retention-bytes N (4194304) --producers N (1) --readers N (2)
recovery: --log-mib LIST (0,64,256) --segment-mib N (64) --stop clean|kill (clean)
          --checkpoint-bytes N (rivetd's default; 0 disables checkpoints)
          --tail-kib N (1024): kill only, appended after the checkpoint settles
          --rebuild-indexes: delete the indexes before each start
          --durability fsync|os-buffered (os-buffered)
)";

int usage_error(std::string_view why) {
    (void)std::fprintf(stderr, "rivet-bench: %.*s\n\n%.*s", static_cast<int>(why.size()),
                       why.data(), static_cast<int>(kUsage.size()), kUsage.data());
    return 2;
}

class Options {
  public:
    Options(std::vector<std::string_view> args, std::set<std::string_view> flags)
        : flags_(std::move(flags)) {
        for (std::size_t i = 0; i < args.size(); ++i) {
            std::string_view a = args[i];
            if (!a.starts_with("--")) {
                error_ = "unexpected argument " + std::string(a);
                return;
            }
            std::string value;
            if (const auto eq = a.find('='); eq != std::string_view::npos) {
                value = std::string(a.substr(eq + 1));
                a = a.substr(0, eq);
            } else if (flags_.contains(a)) {
                value = "true";
            } else if (i + 1 < args.size()) {
                value = std::string(args[++i]);
            } else {
                error_ = std::string(a) + " needs a value";
                return;
            }
            if (!values_.emplace(std::string(a), value).second) {
                error_ = std::string(a) + " given twice";
                return;
            }
        }
    }

    [[nodiscard]] const std::string& error() const { return error_; }
    [[nodiscard]] bool has(std::string_view name) {
        used_.insert(std::string(name));
        return values_.contains(std::string(name));
    }
    std::string text(std::string_view name, std::string fallback) {
        used_.insert(std::string(name));
        const auto it = values_.find(std::string(name));
        return it == values_.end() ? std::move(fallback) : it->second;
    }
    template <typename T>
    T number(std::string_view name, T fallback) {
        const std::string v = text(name, "");
        if (v.empty()) {
            return fallback;
        }
        T out{};
        const auto [end, ec] = std::from_chars(v.data(), v.data() + v.size(), out);
        if (ec != std::errc() || end != v.data() + v.size()) {
            fail(std::format("{} takes a number, not '{}'", name, v));
        }
        return out;
    }
    template <typename T>
    std::vector<T> list(std::string_view name, std::vector<T> fallback) {
        const std::string v = text(name, "");
        if (v.empty()) {
            return fallback;
        }
        std::vector<T> out;
        for (std::size_t start = 0; start <= v.size();) {
            const std::size_t comma = std::min(v.find(',', start), v.size());
            T x{};
            const auto [end, ec] = std::from_chars(v.data() + start, v.data() + comma, x);
            if (ec != std::errc() || end != v.data() + comma) {
                fail(std::format("{} takes a comma-separated list of numbers", name));
                return out;
            }
            out.push_back(x);
            start = comma + 1;
        }
        return out;
    }
    std::chrono::milliseconds seconds(std::string_view name, double fallback) {
        const double s = number<double>(name, fallback);
        if (s < 0) {
            fail(std::format("{} cannot be negative", name));
        }
        return std::chrono::milliseconds(static_cast<std::int64_t>(s * 1000.0));
    }
    rivet::Durability durability(std::string_view name) {
        const std::string v = text(name, "fsync");
        if (v == "os-buffered") {
            return rivet::Durability::os_buffered;
        }
        if (v != "fsync") {
            fail(std::format("{} is fsync or os-buffered", name));
        }
        return rivet::Durability::fsync;
    }
    void fail(std::string why) {
        if (error_.empty()) {
            error_ = std::move(why);
        }
    }
    // Every option given must have been consumed by the workload.
    void check_unused() {
        for (const auto& [name, value] : values_) {
            if (!used_.contains(name)) {
                fail("unknown option " + name + " for this workload");
            }
        }
    }

  private:
    std::set<std::string_view> flags_;
    std::map<std::string, std::string> values_;
    std::set<std::string> used_;
    std::string error_;
};

}  // namespace

int main(int argc, char** argv) {
    const std::vector<std::string_view> args(argv + 1, argv + argc);
    if (args.empty() || args[0] == "--help" || args[0] == "-h") {
        (void)std::fputs(std::string(kUsage).c_str(), args.empty() ? stderr : stdout);
        return args.empty() ? 2 : 0;
    }
    const std::string workload(args[0]);
    static const std::set<std::string> kWorkloads{"publish",       "fetch",     "e2e",
                                                  "slow-consumer", "retention", "recovery"};
    if (!kWorkloads.contains(workload)) {
        return usage_error("unknown workload " + workload);
    }
    Options o({args.begin() + 1, args.end()}, {"--keep-data", "--rebuild-indexes"});
    if (!o.error().empty()) {
        return usage_error(o.error());
    }
    b::Timing timing{.warmup = o.seconds("--warmup", 2),
                     .duration = o.seconds("--duration", 10),
                     .repetitions = o.number<int>("--repetitions", 3),
                     .seed = o.number<std::uint64_t>("--seed", 1)};
    const std::string json_path = o.text("--json", "");
    const fs::path rivetd = o.text("--rivetd", RIVET_BENCH_RIVETD);
    const bool keep = o.has("--keep-data");
    const std::string server = o.text("--server", "");
    const auto server_pid = o.number<int>("--server-pid", 0);
    const auto metrics_port = o.number<std::uint16_t>("--metrics-port", 0);
    const char* tmp = std::getenv("TMPDIR");  // NOLINT(concurrency-mt-unsafe): before any thread
    fs::path data_dir = o.text("--data-dir", "");
    const bool own_dir = data_dir.empty();
    if (own_dir) {
        data_dir = fs::path(tmp != nullptr ? tmp : "/tmp")
                   / std::format("rivet-bench-{}-{}", ::getpid(), workload);
    }

    // Workload parameters.
    b::PublishParams publish;
    b::FetchParams fetch;
    b::EndToEndParams e2e;
    b::SlowConsumerParams slow;
    b::RetentionParams retention;
    b::RecoveryParams recovery;
    if (workload == "publish") {
        publish.payload_bytes = o.list<std::size_t>("--payload-bytes", publish.payload_bytes);
        publish.batch_records = o.list<std::uint32_t>("--batch-records", publish.batch_records);
        publish.producers = o.number<std::uint32_t>("--producers", 1);
        publish.in_flight = o.number<std::uint32_t>("--in-flight", 1);
        publish.partitions = o.number<std::uint32_t>("--partitions", 1);
        publish.durability = o.durability("--durability");
        const std::string model = o.text("--model", "closed");
        publish.model = model == "open" ? b::LoadModel::open : b::LoadModel::closed;
        if (model != "open" && model != "closed") {
            o.fail("--model is closed or open");
        }
        publish.rate = o.number<double>("--rate", 0);
        if (publish.model == b::LoadModel::open && publish.rate <= 0) {
            o.fail("--model open needs --rate");
        }
    } else if (workload == "fetch") {
        fetch.payload_bytes = o.number<std::size_t>("--payload-bytes", fetch.payload_bytes);
        fetch.records = o.number<std::uint64_t>("--records", fetch.records);
        fetch.partitions = o.number<std::uint32_t>("--partitions", fetch.partitions);
        fetch.consumers = o.number<std::uint32_t>("--consumers", fetch.consumers);
        fetch.fetch_bytes = o.number<std::uint32_t>("--fetch-bytes", fetch.fetch_bytes);
    } else if (workload == "e2e") {
        e2e.payload_bytes = o.number<std::size_t>("--payload-bytes", e2e.payload_bytes);
        e2e.rate = o.number<double>("--rate", e2e.rate);
        e2e.partitions = o.number<std::uint32_t>("--partitions", e2e.partitions);
        e2e.durability = o.durability("--durability");
        e2e.linger = std::chrono::milliseconds(o.number<std::int64_t>("--linger-ms", 1));
    } else if (workload == "slow-consumer") {
        slow.payload_bytes = o.number<std::size_t>("--payload-bytes", slow.payload_bytes);
        slow.producers = o.number<std::uint32_t>("--producers", slow.producers);
        slow.consume_rate = o.number<double>("--consume-rate", slow.consume_rate);
        slow.fetch_bytes = o.number<std::uint32_t>("--fetch-bytes", slow.fetch_bytes);
        slow.stalled_readers = o.number<std::uint32_t>("--stalled-readers", slow.stalled_readers);
        slow.stalled_requests =
            o.number<std::uint32_t>("--stalled-requests", slow.stalled_requests);
        // One run, recorded as a time series.
        if (o.has("--repetitions") && timing.repetitions != 1) {
            o.fail("slow-consumer runs once and records a time series; --repetitions must be 1");
        }
        timing.repetitions = 1;
    } else if (workload == "retention") {
        retention.payload_bytes = o.number<std::size_t>("--payload-bytes", retention.payload_bytes);
        retention.segment_bytes =
            o.number<std::uint64_t>("--segment-bytes", retention.segment_bytes);
        retention.retention_bytes =
            o.number<std::uint64_t>("--retention-bytes", retention.retention_bytes);
        retention.producers = o.number<std::uint32_t>("--producers", retention.producers);
        retention.readers = o.number<std::uint32_t>("--readers", retention.readers);
    } else {
        recovery.log_mib = o.list<std::uint64_t>("--log-mib", recovery.log_mib);
        recovery.segment_mib = o.number<std::uint64_t>("--segment-mib", recovery.segment_mib);
        const std::string stop = o.text("--stop", "clean");
        if (stop != "clean" && stop != "kill") {
            o.fail("--stop is clean or kill");
        }
        recovery.stop = stop == "kill" ? b::StopMode::kill : b::StopMode::clean;
        if (o.has("--checkpoint-bytes")) {
            recovery.checkpoint_bytes = o.number<std::uint64_t>("--checkpoint-bytes", 0);
        }
        if (o.has("--tail-kib")) {
            if (recovery.stop != b::StopMode::kill) {
                o.fail("--tail-kib applies to --stop kill");
            }
            recovery.tail_kib = o.number<std::uint64_t>("--tail-kib", recovery.tail_kib);
        }
        recovery.rebuild_indexes = o.has("--rebuild-indexes");
        if (o.has("--durability")) {
            recovery.durability = o.durability("--durability");
        }
        if (!server.empty()) {
            o.fail("recovery starts rivetd itself; --server does not apply");
        }
    }
    o.check_unused();
    if (!o.error().empty()) {
        return usage_error(o.error());
    }
    if (timing.repetitions < 1) {
        return usage_error("--repetitions must be at least 1");
    }

    // The target.
    b::Target target;
    std::unique_ptr<b::SpawnedServer> spawned;
    std::error_code ec;
    if (workload == "recovery") {
        fs::create_directories(data_dir, ec);
        recovery.rivetd = rivetd;
        recovery.work_dir = data_dir;
    } else if (!server.empty()) {
        const auto colon = server.rfind(':');
        std::uint16_t port = 0;
        const char* port_end = server.data() + server.size();
        if (colon == std::string::npos || colon == 0
            || std::from_chars(server.data() + colon + 1, port_end, port).ptr != port_end
            || port == 0) {
            return usage_error("--server is HOST:PORT");
        }
        target.client.host = server.substr(0, colon);
        target.client.port = port;
        if (server_pid > 0) {
            target.pid = server_pid;
        }
        if (metrics_port > 0) {
            target.metrics_port = metrics_port;
        }
    } else {
        fs::create_directories(data_dir.parent_path(), ec);
        b::SpawnOptions spawn{.rivetd = rivetd, .data_dir = data_dir / "data"};
        fs::create_directories(data_dir, ec);
        if (workload == "retention") {
            // Retention runs at the maintenance interval (default 10 s).
            spawn.settings["storage"]["maintenance_interval"] = "100ms";
        }
        auto started = b::SpawnedServer::start(spawn, std::chrono::seconds(60));
        if (!started.ok()) {
            (void)std::fprintf(stderr, "rivet-bench: %s\n", started.error().to_string().c_str());
            return 1;
        }
        spawned = std::move(started).value();
        target.client.port = spawned->port();
        target.pid = spawned->pid();
        target.metrics_port = spawned->metrics_port();
    }
    target.client.client_name = "rivet-bench";

    std::string json;
    std::string summary;
    rivet::operations::JsonWriter w(json);
    w.begin_object();
    w.key("schema_version").number(std::uint64_t{1});
    w.key("tool").string("rivet-bench");
    w.key("started_utc").string(b::utc_now());
    std::string command;
    for (int i = 0; i < argc; ++i) {
        command += (i > 0 ? " " : "") + std::string(argv[i]);
    }
    w.key("command_line").string(command);
    w.key("workload").string(workload);
    w.key("target").begin_object();
    w.key("mode").string(workload == "recovery" ? "spawned per measurement"
                         : spawned              ? "spawned"
                                                : "external");
    w.key("rivetd").string(spawned || workload == "recovery" ? rivetd.string() : server);
    w.end_object();
    w.key("timing").begin_object();
    w.key("warmup_seconds").real(static_cast<double>(timing.warmup.count()) / 1000.0);
    w.key("measurement_seconds").real(static_cast<double>(timing.duration.count()) / 1000.0);
    w.key("repetitions").number(static_cast<std::int64_t>(timing.repetitions));
    w.key("seed").number(timing.seed);
    w.end_object();
    w.key("environment").begin_object();
    // An external server's storage is unknown unless --data-dir names it.
    b::write_environment(w, !server.empty() && own_dir ? fs::path() : data_dir);
    w.end_object();
    w.key("results").begin_array();

    const b::Report report{.json = &w, .summary = &summary};
    rivet::Status status;
    if (workload == "publish") {
        status = b::run_publish(target, timing, publish, report);
    } else if (workload == "fetch") {
        status = b::run_fetch(target, timing, fetch, report);
    } else if (workload == "e2e") {
        status = b::run_end_to_end(target, timing, e2e, report);
    } else if (workload == "slow-consumer") {
        status = b::run_slow_consumer(target, timing, slow, report);
    } else if (workload == "retention") {
        status = b::run_retention(target, timing, retention, report);
    } else {
        status = b::run_recovery(timing, recovery, report);
    }
    // Stop rivetd before removing its directory; an unclean exit fails the run.
    if (spawned) {
        if (const rivet::Status stopped = spawned->stop_cleanly(std::chrono::seconds(60));
            !stopped.ok() && status.ok()) {
            status = stopped;
        }
        spawned.reset();
    }
    if (own_dir && !keep) {
        fs::remove_all(data_dir, ec);  // rivetd's config, log and ready file live inside it
    }
    if (!status.ok()) {
        (void)std::fprintf(stderr, "rivet-bench: %s failed: %s\n", workload.c_str(),
                           status.error().to_string().c_str());
        return 1;
    }
    w.end_array();
    w.key("finished_utc").string(b::utc_now());
    w.key("load_average_at_end").string(b::load_average());
    b::write_pressure(w, "pressure_at_end");
    w.end_object();
    json.push_back('\n');
    (void)std::fputs(summary.c_str(), stdout);
    if (!json_path.empty()) {
        std::ofstream out(json_path, std::ios::trunc);
        out << json;
        if (!out) {
            (void)std::fprintf(stderr, "rivet-bench: cannot write %s\n", json_path.c_str());
            return 1;
        }
    }
    return 0;
}

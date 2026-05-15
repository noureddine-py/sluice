#include "workloads.hpp"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <cmath>
#include <condition_variable>
#include <csignal>
#include <cstring>
#include <deque>
#include <format>
#include <fstream>
#include <future>
#include <mutex>
#include <numeric>
#include <random>
#include <thread>

#include <rivet/consumer.hpp>
#include <rivet/producer.hpp>

#include "base/try.hpp"
#include "environment.hpp"
#include "histogram.hpp"
#include "io/file_system.hpp"
#include "server.hpp"
#include "stalled_reader.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/segment.hpp"

namespace rivet::bench {
namespace {

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;
using operations::JsonWriter;
using std::chrono::duration;
using std::chrono::nanoseconds;

constexpr int kWarmup = 0;
constexpr int kMeasure = 1;
constexpr int kDone = 2;

std::uint64_t ns(Clock::duration d) {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<nanoseconds>(d).count());
}

double seconds(Clock::duration d) {
    return duration<double>(d).count();
}

// Payload bytes from a seeded generator: incompressible, reproducible.
std::string payload(std::size_t size, std::uint64_t seed) {
    std::mt19937_64 rng(seed);
    std::string out(size, '\0');
    for (std::size_t i = 0; i < size; i += 8) {
        const std::uint64_t v = rng();
        std::memcpy(out.data() + i, &v, std::min<std::size_t>(8, size - i));
    }
    return out;
}

// Seeded exponential inter-arrival times (a Poisson process). Computed from
// mt19937_64's output, whose sequence the standard fixes, rather than with
// std::exponential_distribution, whose algorithm it does not.
class Arrivals {
  public:
    Arrivals(double rate, std::uint64_t seed) : rate_(rate), rng_(seed) {}
    Clock::duration next() {
        const double u = static_cast<double>((rng_() >> 11U) + 1) * 0x1.0p-53;  // (0, 1]
        return std::chrono::duration_cast<Clock::duration>(duration<double>(-std::log(u) / rate_));
    }

  private:
    double rate_;
    std::mt19937_64 rng_;
};

struct Stats {
    double mean = 0, stddev = 0, min = 0, max = 0;
};

Stats stats_of(const std::vector<double>& v) {
    Stats s;
    if (v.empty()) {
        return s;
    }
    s.mean = std::accumulate(v.begin(), v.end(), 0.0) / static_cast<double>(v.size());
    double sq = 0;
    for (const double x : v) {
        sq += (x - s.mean) * (x - s.mean);
    }
    s.stddev = v.size() > 1 ? std::sqrt(sq / static_cast<double>(v.size() - 1)) : 0;
    s.min = *std::min_element(v.begin(), v.end());
    s.max = *std::max_element(v.begin(), v.end());
    return s;
}

void write_stats(JsonWriter& w, std::string_view name, const std::vector<double>& v) {
    const Stats s = stats_of(v);
    w.key(name).begin_object();
    w.key("mean").real(s.mean);
    w.key("stddev").real(s.stddev);
    w.key("min").real(s.min);
    w.key("max").real(s.max);
    w.key("samples").number(std::uint64_t{v.size()});
    w.end_object();
}

void write_percentile(JsonWriter& w, std::string_view name, const Histogram& h, double q) {
    w.key(name);
    if (const auto v = h.supported_percentile(q)) {
        w.number(*v);
    } else {
        w.null();
    }
}

void write_latency(JsonWriter& w, std::string_view name, const Histogram& h, bool buckets) {
    w.key(name).begin_object();
    w.key("count").number(h.count());
    w.key("min").number(h.min());
    w.key("mean").real(h.mean());
    write_percentile(w, "p50", h, 50);
    write_percentile(w, "p90", h, 90);
    write_percentile(w, "p99", h, 99);
    write_percentile(w, "p99_9", h, 99.9);
    w.key("max").number(h.max());
    if (buckets) {
        w.key("buckets").begin_array();
        for (const auto& b : h.buckets()) {
            w.begin_array().number(b.low).number(b.high).number(b.count).end_array();
        }
        w.end_array();
    }
    w.end_object();
}

std::string latency_text(const Histogram& h) {
    const auto ms = [](std::optional<std::uint64_t> v) {
        return v ? std::format("{:.3f}", static_cast<double>(*v) / 1e6) : std::string("-");
    };
    return std::format("p50 {} p99 {} p99.9 {} max {} ms (n={})", ms(h.supported_percentile(50)),
                       ms(h.supported_percentile(99)), ms(h.supported_percentile(99.9)),
                       ms(h.max()), h.count());
}

// Server resource use and counters over one measurement window.
class ServerWindow {
  public:
    explicit ServerWindow(const Target& target) : target_(target) {
        if (target_.pid) {
            start_ = sample_process(*target_.pid);
        }
        start_metrics_ = scrape();
        started_ = Clock::now();
    }

    void finish() {
        elapsed_ = Clock::now() - started_;
        if (target_.pid) {
            end_ = sample_process(*target_.pid);
        }
        end_metrics_ = scrape();
    }

    [[nodiscard]] std::optional<double> metric_delta(std::string_view name) const {
        const auto a = metric_sum(start_metrics_, name);
        const auto b = metric_sum(end_metrics_, name);
        return a && b ? std::optional(*b - *a) : std::nullopt;
    }

    void write(JsonWriter& w) const {
        w.key("server").begin_object();
        if (start_ && end_) {
            w.key("rss_kib_start").number(start_->rss_kib);
            w.key("rss_kib_end").number(end_->rss_kib);
            w.key("peak_rss_kib").number(end_->peak_rss_kib);
            const double cpu = end_->cpu_seconds - start_->cpu_seconds;
            w.key("cpu_seconds").real(cpu);
            w.key("cpu_cores_used").real(cpu / seconds(elapsed_));
        } else {
            w.key("note").string("server process not sampled (no pid)");
        }
        for (const std::string_view m :
             {"rivet_storage_syncs_total", "rivet_publish_acks_durable_total",
              "rivet_publish_acks_written_total", "rivet_retention_segments_removed_total"}) {
            if (const auto d = metric_delta(m)) {
                w.key(m).real(*d);
            }
        }
        w.end_object();
    }

  private:
    std::string scrape() const {
        if (!target_.metrics_port) {
            return {};
        }
        auto body = http_get(*target_.metrics_port, "/metrics");
        return body.ok() ? std::move(body).value() : std::string();
    }

    const Target& target_;
    std::optional<ProcessSample> start_;
    std::optional<ProcessSample> end_;
    std::string start_metrics_;
    std::string end_metrics_;
    Clock::time_point started_;
    Clock::duration elapsed_{};
};

// One measurement window driven by worker threads: warm-up, measure, stop.
struct Window {
    std::atomic<int> phase{kWarmup};
    Clock::time_point measure_start{};
    Clock::time_point measure_end{};

    // Whether something that started at `t` falls in the measurement window.
    // measure_start and measure_end are written before the phase changes and
    // read only after it is seen to have changed.
    [[nodiscard]] bool covers(Clock::time_point t) const {
        const int ph = phase.load();
        return ph != kWarmup && t >= measure_start && (ph == kMeasure || t < measure_end);
    }

    // Runs warm-up then the measurement; the ServerWindow covers the latter.
    template <typename F>
    void run(const Timing& timing, const Target& target, F&& on_window) {
        std::this_thread::sleep_for(timing.warmup);
        ServerWindow server(target);
        measure_start = Clock::now();
        phase.store(kMeasure);
        std::this_thread::sleep_for(timing.duration);
        measure_end = Clock::now();
        phase.store(kDone);
        server.finish();
        on_window(server);
    }
};

Result<Client> connect(const Target& target) {
    return Client::connect(target.client);
}

std::string topic_name(std::string_view kind, std::uint64_t seed, std::uint64_t n) {
    return std::format("bench-{}-{}-{}-{}", kind, seed, n,
                       Clock::now().time_since_epoch().count() % 1'000'000);
}

// Throughput fields shared by every throughput workload.
struct Throughput {
    std::uint64_t records = 0;
    std::uint64_t bytes = 0;
    std::uint64_t requests = 0;
    std::uint64_t errors = 0;
    std::string first_error;
};

void write_throughput(JsonWriter& w, const Throughput& t, double window_seconds) {
    w.key("seconds").real(window_seconds);
    w.key("requests").number(t.requests);
    w.key("records").number(t.records);
    w.key("payload_bytes").number(t.bytes);
    w.key("records_per_second").real(static_cast<double>(t.records) / window_seconds);
    w.key("payload_mib_per_second")
        .real(static_cast<double>(t.bytes) / window_seconds / (1024.0 * 1024.0));
    w.key("errors").number(t.errors);
    if (!t.first_error.empty()) {
        w.key("first_error").string(t.first_error);
    }
}

}  // namespace

// ---------------------------------------------------------------- publish

Status run_publish(const Target& target, const Timing& timing, const PublishParams& params,
                   const Report& report) {
    JsonWriter& w = *report.json;
    std::uint64_t case_number = 0;
    for (const std::size_t size : params.payload_bytes) {
        for (const std::uint32_t batch : params.batch_records) {
            ++case_number;
            RIVET_ASSIGN_OR_RETURN(Client admin, connect(target));
            const std::string topic = topic_name("publish", timing.seed, case_number);
            RIVET_ASSIGN_OR_RETURN(
                const auto created,
                admin.create_topic(topic, params.partitions,
                                   TopicSettings{.durability = params.durability}));
            (void)created;
            const std::uint32_t workers = params.producers * params.in_flight;
            std::vector<Client> clients;
            for (std::uint32_t c = 0; c < params.producers; ++c) {
                RIVET_ASSIGN_OR_RETURN(Client client, connect(target));
                clients.push_back(std::move(client));
            }

            w.begin_object();
            w.key("workload").string("publish");
            w.key("parameters").begin_object();
            w.key("payload_bytes").number(std::uint64_t{size});
            w.key("batch_records").number(std::uint64_t{batch});
            w.key("producers").number(std::uint64_t{params.producers});
            w.key("in_flight_per_producer").number(std::uint64_t{params.in_flight});
            w.key("partitions").number(std::uint64_t{params.partitions});
            w.key("durability").string(to_string(params.durability));
            w.key("load_model").string(params.model == LoadModel::open ? "open" : "closed");
            if (params.model == LoadModel::open) {
                w.key("target_batches_per_second").real(params.rate);
            }
            w.end_object();
            w.key("repetitions").begin_array();

            std::vector<double> rates;
            std::vector<double> mibs;
            Histogram all;
            for (int rep = 0; rep < timing.repetitions; ++rep) {
                Window window;
                std::vector<Histogram> hist(workers);
                std::vector<Throughput> totals(workers);
                // Open loop: a scheduler hands intended start times to workers.
                std::mutex mu;
                std::condition_variable cv;
                std::deque<Clock::time_point> arrivals;
                // In-window arrivals never sent: refused by a full backlog (one
                // second of arrivals), or still queued when the drain gave up.
                std::uint64_t dropped = 0;
                const std::size_t backlog_limit =
                    std::max<std::size_t>(100, static_cast<std::size_t>(params.rate));
                constexpr auto kDrain = std::chrono::seconds(10);

                std::vector<std::thread> threads;
                threads.reserve(workers + 1);
                for (std::uint32_t t = 0; t < workers; ++t) {
                    threads.emplace_back([&, t] {
                        Client& client = clients[t % params.producers];
                        const std::uint32_t partition = t % params.partitions;
                        std::vector<Record> records(
                            batch, Record{.value = payload(size, timing.seed * 1000 + t)});
                        for (;;) {
                            Clock::time_point intended = Clock::now();
                            if (params.model == LoadModel::open) {
                                std::unique_lock lock(mu);
                                cv.wait(lock, [&] {
                                    return !arrivals.empty() || window.phase.load() == kDone;
                                });
                                if (arrivals.empty()
                                    || (window.phase.load() == kDone
                                        && Clock::now() > window.measure_end + kDrain)) {
                                    return;
                                }
                                intended = arrivals.front();
                                arrivals.pop_front();
                            } else if (window.phase.load() == kDone) {
                                return;
                            }
                            const int started_in = window.phase.load();
                            const auto result = client.publish(topic, partition, records);
                            const auto done = Clock::now();
                            // Which latencies are sampled. Closed loop: requests
                            // issued and completed inside the window. Open loop:
                            // requests intended inside it, wherever they complete,
                            // so a backlog's queueing time is charged in full.
                            const bool sampled =
                                params.model == LoadModel::open
                                    ? window.covers(intended)
                                    : started_in == kMeasure && window.phase.load() == kMeasure;
                            // Throughput counts acknowledgements inside the window
                            // (for the closed loop the same requests as above).
                            const bool acknowledged_in_window =
                                params.model == LoadModel::open ? window.covers(done) : sampled;
                            Throughput& tp = totals[t];
                            if (result.ok() && acknowledged_in_window) {
                                tp.records += batch;
                                tp.bytes += static_cast<std::uint64_t>(batch) * size;
                            }
                            if (!sampled) {
                                continue;
                            }
                            ++tp.requests;
                            if (result.ok()) {
                                hist[t].record(ns(done - intended));
                            } else {
                                ++tp.errors;
                                if (tp.first_error.empty()) {
                                    tp.first_error = result.error().to_string();
                                }
                            }
                        }
                    });
                }
                if (params.model == LoadModel::open) {
                    threads.emplace_back([&] {
                        Arrivals schedule(params.rate,
                                          timing.seed * 7919 + static_cast<std::uint64_t>(rep));
                        auto next = Clock::now();
                        while (window.phase.load() != kDone) {
                            next += schedule.next();
                            std::this_thread::sleep_until(next);
                            const std::scoped_lock lock(mu);
                            if (arrivals.size() >= backlog_limit) {
                                // Never sent, so never measured: reported, and the
                                // run's latencies understate what callers would see.
                                if (window.covers(next)) {
                                    ++dropped;
                                }
                                continue;
                            }
                            arrivals.push_back(next);
                            cv.notify_one();
                        }
                        cv.notify_all();
                    });
                }
                std::optional<ServerWindow> server_window;
                window.run(timing, target, [&](ServerWindow& s) { server_window.emplace(s); });
                // Workers drain the arrivals already scheduled: they fall in the
                // window, and leaving them out would hide the slowest requests.
                cv.notify_all();
                for (std::thread& th : threads) {
                    th.join();
                }
                dropped += static_cast<std::uint64_t>(
                    std::count_if(arrivals.begin(), arrivals.end(),
                                  [&](Clock::time_point a) { return window.covers(a); }));

                Histogram merged;
                Throughput total;
                for (std::uint32_t t = 0; t < workers; ++t) {
                    merged.merge(hist[t]);
                    total.records += totals[t].records;
                    total.bytes += totals[t].bytes;
                    total.requests += totals[t].requests;
                    total.errors += totals[t].errors;
                    if (total.first_error.empty()) {
                        total.first_error = totals[t].first_error;
                    }
                }
                const double secs = seconds(window.measure_end - window.measure_start);
                rates.push_back(static_cast<double>(total.records) / secs);
                mibs.push_back(static_cast<double>(total.bytes) / secs / (1024.0 * 1024.0));
                all.merge(merged);
                w.begin_object();
                write_throughput(w, total, secs);
                if (params.model == LoadModel::open) {
                    w.key("dropped_arrivals").number(dropped);
                    w.key("saturated").boolean(dropped > 0);
                }
                write_latency(w, "ack_latency_ns", merged, true);
                if (server_window) {
                    server_window->write(w);
                }
                w.end_object();
            }
            w.end_array();
            w.key("summary").begin_object();
            write_stats(w, "records_per_second", rates);
            write_stats(w, "payload_mib_per_second", mibs);
            write_latency(w, "ack_latency_ns", all, false);
            w.end_object();
            w.end_object();

            const Stats r = stats_of(rates);
            const Stats m = stats_of(mibs);
            *report.summary += std::format(
                "publish {:>6} B x {:>4} rec/batch {:<11} {}x{} {:<6} {:>9.0f} rec/s (sd {:.0f}) "
                "{:>7.2f} MiB/s; ack {}\n",
                size, batch, to_string(params.durability), params.producers, params.in_flight,
                params.model == LoadModel::open ? std::format("open@{:.0f}", params.rate)
                                                : std::string("closed"),
                r.mean, r.stddev, m.mean, latency_text(all));
        }
    }
    return {};
}

// ---------------------------------------------------------------- fetch

Status run_fetch(const Target& target, const Timing& timing, const FetchParams& params,
                 const Report& report) {
    RIVET_ASSIGN_OR_RETURN(Client admin, connect(target));
    const std::string topic = topic_name("fetch", timing.seed, 0);
    RIVET_ASSIGN_OR_RETURN(
        const auto created,
        admin.create_topic(topic, params.partitions,
                           TopicSettings{.durability = Durability::os_buffered}));
    (void)created;
    // Preload: batches of 500 records, partitions in turn.
    const std::vector<Record> batch(500,
                                    Record{.value = payload(params.payload_bytes, timing.seed)});
    const std::uint64_t per_partition = params.records / params.partitions;
    for (std::uint32_t p = 0; p < params.partitions; ++p) {
        for (std::uint64_t n = 0; n < per_partition; n += batch.size()) {
            if (const auto r = admin.publish(topic, p, batch); !r.ok()) {
                return with_context(r.error(), "preloading the fetch topic");
            }
        }
    }

    JsonWriter& w = *report.json;
    w.begin_object();
    w.key("workload").string("fetch");
    w.key("parameters").begin_object();
    w.key("payload_bytes").number(std::uint64_t{params.payload_bytes});
    w.key("preloaded_records").number(per_partition * params.partitions);
    w.key("partitions").number(std::uint64_t{params.partitions});
    w.key("consumers").number(std::uint64_t{params.consumers});
    w.key("fetch_max_bytes").number(std::uint64_t{params.fetch_bytes});
    w.end_object();
    w.key("repetitions").begin_array();
    std::vector<double> rates;
    std::vector<double> mibs;
    Histogram all;
    for (int rep = 0; rep < timing.repetitions; ++rep) {
        Window window;
        std::vector<Histogram> hist(params.consumers);
        std::vector<Throughput> totals(params.consumers);
        std::vector<std::thread> threads;
        threads.reserve(params.consumers);
        for (std::uint32_t c = 0; c < params.consumers; ++c) {
            threads.emplace_back([&, c] {
                auto client = connect(target);
                if (!client.ok()) {
                    totals[c].first_error = client.error().to_string();
                    return;
                }
                std::vector<std::uint32_t> mine;
                for (std::uint32_t p = c % params.partitions; p < params.partitions;
                     p += params.consumers) {
                    mine.push_back(p);
                }
                if (mine.empty()) {
                    mine.push_back(c % params.partitions);
                }
                std::vector<std::uint64_t> offset(mine.size(), 0);
                for (std::size_t i = 0; window.phase.load() != kDone; i = (i + 1) % mine.size()) {
                    const int started_in = window.phase.load();
                    const auto t0 = Clock::now();
                    const auto r = client->fetch(topic, mine[i], offset[i],
                                                 FetchOptions{.max_bytes = params.fetch_bytes});
                    const auto t1 = Clock::now();
                    const bool counts = started_in == kMeasure && window.phase.load() == kMeasure;
                    if (!r.ok()) {
                        if (counts) {
                            ++totals[c].errors;
                            totals[c].first_error = r.error().to_string();
                        }
                        continue;
                    }
                    offset[i] = r->next_offset >= r->high_watermark ? 0 : r->next_offset;
                    if (counts) {
                        ++totals[c].requests;
                        hist[c].record(ns(t1 - t0));
                        totals[c].records += r->messages.size();
                        for (const Message& m : r->messages) {
                            totals[c].bytes += m.value.size();
                        }
                    }
                }
            });
        }
        std::optional<ServerWindow> server_window;
        window.run(timing, target, [&](ServerWindow& s) { server_window.emplace(s); });
        for (std::thread& th : threads) {
            th.join();
        }
        Histogram merged;
        Throughput total;
        for (std::uint32_t c = 0; c < params.consumers; ++c) {
            merged.merge(hist[c]);
            total.records += totals[c].records;
            total.bytes += totals[c].bytes;
            total.requests += totals[c].requests;
            total.errors += totals[c].errors;
            if (total.first_error.empty()) {
                total.first_error = totals[c].first_error;
            }
        }
        const double secs = seconds(window.measure_end - window.measure_start);
        rates.push_back(static_cast<double>(total.records) / secs);
        mibs.push_back(static_cast<double>(total.bytes) / secs / (1024.0 * 1024.0));
        all.merge(merged);
        w.begin_object();
        write_throughput(w, total, secs);
        write_latency(w, "fetch_latency_ns", merged, true);
        if (server_window) {
            server_window->write(w);
        }
        w.end_object();
    }
    w.end_array();
    w.key("summary").begin_object();
    write_stats(w, "records_per_second", rates);
    write_stats(w, "payload_mib_per_second", mibs);
    write_latency(w, "fetch_latency_ns", all, false);
    w.end_object();
    w.end_object();
    const Stats r = stats_of(rates);
    const Stats m = stats_of(mibs);
    *report.summary += std::format(
        "fetch {:>6} B, {} consumers x {} partitions: {:>10.0f} rec/s (sd {:.0f}) {:>8.2f} MiB/s; "
        "fetch {}\n",
        params.payload_bytes, params.consumers, params.partitions, r.mean, r.stddev, m.mean,
        latency_text(all));
    return {};
}

// ---------------------------------------------------------------- end to end

Status run_end_to_end(const Target& target, const Timing& timing, const EndToEndParams& params,
                      const Report& report) {
    RIVET_ASSIGN_OR_RETURN(Client admin, connect(target));
    const std::string topic = topic_name("e2e", timing.seed, 0);
    RIVET_ASSIGN_OR_RETURN(const auto created,
                           admin.create_topic(topic, params.partitions,
                                              TopicSettings{.durability = params.durability}));
    (void)created;
    JsonWriter& w = *report.json;
    w.begin_object();
    w.key("workload").string("end_to_end");
    w.key("parameters").begin_object();
    w.key("payload_bytes").number(std::uint64_t{params.payload_bytes});
    w.key("target_records_per_second").real(params.rate);
    w.key("partitions").number(std::uint64_t{params.partitions});
    w.key("durability").string(to_string(params.durability));
    w.key("producer_linger_ms").number(std::int64_t{params.linger.count()});
    w.key("load_model").string("open");
    w.end_object();
    w.key("repetitions").begin_array();
    std::vector<double> rates;
    Histogram all;
    std::uint64_t missing_total = 0;  // sent in a window, not received within the drain time
    const auto epoch = Clock::now();
    for (int rep = 0; rep < timing.repetitions; ++rep) {
        RIVET_ASSIGN_OR_RETURN(
            Producer producer,
            Producer::create(target.client,
                             ProducerOptions{.batch_bytes = 64U << 10U, .linger = params.linger}));
        RIVET_ASSIGN_OR_RETURN(
            Consumer consumer,
            Consumer::create(target.client,
                             ConsumerOptions{.group = std::format("{}-g{}", topic, rep),
                                             .topics = {topic},
                                             .reset = OffsetReset::latest,
                                             .fetch_max_wait = std::chrono::milliseconds(100)}));
        // Wait for the assignment, so the first records are not missed.
        for (int i = 0; i < 100 && consumer.assignment().empty(); ++i) {
            (void)consumer.poll(std::chrono::milliseconds(20));
        }
        Window window;
        Histogram hist;
        std::uint64_t received = 0;
        std::uint64_t sent = 0;
        std::uint64_t send_errors = 0;
        // How many records the sender scheduled inside the window, published
        // once the window has closed; the receiver waits for all of them.
        std::atomic<std::uint64_t> expected{0};
        std::atomic<bool> expected_known{false};
        const std::string pad = payload(params.payload_bytes, timing.seed);
        std::thread sender([&] {
            Arrivals schedule(params.rate, timing.seed * 104729 + static_cast<std::uint64_t>(rep));
            std::vector<std::future<Result<RecordMetadata>>> pending;
            std::vector<Clock::time_point> intended;
            auto next = Clock::now();
            while (window.phase.load() != kDone) {
                next += schedule.next();
                std::this_thread::sleep_until(next);
                intended.push_back(next);
                // The intended send time travels in the record; the latency
                // includes any time send() blocked (no coordinated omission).
                const std::uint64_t stamp = ns(next - epoch);
                std::string value(8, '\0');
                std::memcpy(value.data(), &stamp, 8);
                value += pad;
                pending.push_back(producer.send(topic, Record{.value = std::move(value)}));
                ++sent;
            }
            expected.store(static_cast<std::uint64_t>(
                std::count_if(intended.begin(), intended.end(),
                              [&](Clock::time_point t) { return window.covers(t); })));
            expected_known.store(true);
            (void)producer.flush(std::chrono::seconds(30));
            for (auto& f : pending) {
                if (!f.get().ok()) {
                    ++send_errors;
                }
            }
        });
        std::thread receiver([&] {
            constexpr auto kDrain = std::chrono::seconds(10);
            for (;;) {
                if (window.phase.load() == kDone) {
                    if (expected_known.load() && received >= expected.load()) {
                        return;
                    }
                    if (Clock::now() > window.measure_end + kDrain) {
                        return;  // the shortfall is reported
                    }
                }
                auto messages = consumer.poll(std::chrono::milliseconds(50));
                const auto now = Clock::now();
                if (!messages.ok()) {
                    continue;
                }
                for (const Message& m : *messages) {
                    if (m.value.size() < 8) {
                        continue;
                    }
                    std::uint64_t stamp = 0;
                    std::memcpy(&stamp, m.value.data(), 8);
                    const auto intended = epoch + nanoseconds(stamp);
                    if (window.covers(intended)) {
                        hist.record(ns(now - intended));
                        ++received;
                    }
                }
            }
        });
        std::optional<ServerWindow> server_window;
        window.run(timing, target, [&](ServerWindow& s) { server_window.emplace(s); });
        sender.join();
        receiver.join();
        (void)consumer.close();
        producer.close(std::chrono::seconds(5));
        const double secs = seconds(window.measure_end - window.measure_start);
        rates.push_back(static_cast<double>(received) / secs);
        all.merge(hist);
        w.begin_object();
        w.key("seconds").real(secs);
        w.key("records_sent").number(sent);
        w.key("records_sent_in_window").number(expected.load());
        w.key("records_received_in_window").number(received);
        const std::uint64_t missing = expected.load() > received ? expected.load() - received : 0;
        missing_total += missing;
        w.key("records_missing").number(missing);
        w.key("send_errors").number(send_errors);
        w.key("records_per_second").real(static_cast<double>(received) / secs);
        write_latency(w, "end_to_end_latency_ns", hist, true);
        if (server_window) {
            server_window->write(w);
        }
        w.end_object();
    }
    w.end_array();
    w.key("summary").begin_object();
    write_stats(w, "records_per_second", rates);
    write_latency(w, "end_to_end_latency_ns", all, false);
    w.end_object();
    w.end_object();
    *report.summary += std::format("end-to-end {:>6} B at {:.0f} rec/s {:<11} {}; {} missing\n",
                                   params.payload_bytes, params.rate, to_string(params.durability),
                                   latency_text(all), missing_total);
    return {};
}

// ---------------------------------------------------------------- slow consumer

Status run_slow_consumer(const Target& target, const Timing& timing,
                         const SlowConsumerParams& params, const Report& report) {
    RIVET_ASSIGN_OR_RETURN(Client admin, connect(target));
    const std::string topic = topic_name("slow", timing.seed, 0);
    RIVET_ASSIGN_OR_RETURN(const auto created, admin.create_topic(topic, 1, TopicSettings{}));
    (void)created;
    std::atomic<bool> stop{false};
    std::atomic<std::uint64_t> produced{0};
    std::atomic<std::uint64_t> consumed_offset{0};
    std::vector<std::thread> threads;
    threads.reserve(params.producers + 1);
    for (std::uint32_t p = 0; p < params.producers; ++p) {
        threads.emplace_back([&, p] {
            auto client = connect(target);
            const std::vector<Record> batch(
                100, Record{.value = payload(params.payload_bytes, timing.seed + p)});
            while (client.ok() && !stop.load()) {
                if (client->publish(topic, 0, batch).ok()) {
                    produced.fetch_add(batch.size());
                }
            }
        });
    }
    threads.emplace_back([&] {
        auto client = connect(target);
        auto next = Clock::now();
        std::uint64_t offset = 0;
        while (client.ok() && !stop.load()) {
            const auto r =
                client->fetch(topic, 0, offset, FetchOptions{.max_bytes = params.fetch_bytes});
            if (r.ok()) {
                offset = r->next_offset;
                consumed_offset.store(offset);
                // Pace to consume_rate: this many records "take" this long.
                next += std::chrono::duration_cast<Clock::duration>(duration<double>(
                    static_cast<double>(r->messages.size()) / params.consume_rate));
                std::this_thread::sleep_until(next);
            }
        }
    });

    JsonWriter& w = *report.json;
    w.begin_object();
    w.key("workload").string("slow_consumer");
    w.key("parameters").begin_object();
    w.key("payload_bytes").number(std::uint64_t{params.payload_bytes});
    w.key("producers").number(std::uint64_t{params.producers});
    w.key("consume_records_per_second").real(params.consume_rate);
    w.key("consumer_fetch_max_bytes").number(std::uint64_t{params.fetch_bytes});
    w.key("stalled_readers").number(std::uint64_t{params.stalled_readers});
    w.key("stalled_requests_per_reader").number(std::uint64_t{params.stalled_requests});
    w.key("stalled_fetch_max_bytes").number(std::uint64_t{params.stalled_fetch_bytes});
    w.end_object();
    std::this_thread::sleep_for(timing.warmup);
    // 0 when the server is not sampled (GCC misjudges an optional here).
    std::uint64_t rss_before = 0;
    if (target.pid) {
        if (const auto s = sample_process(*target.pid)) {
            rss_before = s->rss_kib;
        }
    }
    std::vector<StalledReader> stalled;
    for (std::uint32_t i = 0; i < params.stalled_readers; ++i) {
        auto reader = StalledReader::open(target.client, topic, 0, params.stalled_requests,
                                          params.stalled_fetch_bytes);
        if (!reader.ok()) {
            stop.store(true);
            for (std::thread& t : threads) {
                t.join();
            }
            return with_context(reader.error(), "opening a stalled reader");
        }
        stalled.push_back(std::move(reader).value());
    }
    if (rss_before > 0) {
        w.key("server_rss_kib_before_stalled_readers").number(rss_before);
    }
    w.key("samples").begin_array();
    const auto start = Clock::now();
    std::uint64_t max_rss = 0;
    std::uint64_t min_rss = ~std::uint64_t{0};
    double max_outbound = 0;
    std::uint64_t last_lag = 0;
    const std::uint64_t produced_at_start = produced.load();
    while (Clock::now() - start < timing.duration) {
        std::this_thread::sleep_for(std::chrono::milliseconds(250));
        const auto offsets = admin.list_offsets(topic, 0, OffsetQuery::latest());
        const std::uint64_t hwm = offsets.ok() ? offsets->high_watermark : 0;
        const std::uint64_t lag = hwm - std::min(hwm, consumed_offset.load());
        last_lag = lag;
        w.begin_object();
        w.key("t_seconds").real(seconds(Clock::now() - start));
        w.key("consumer_lag_records").number(lag);
        if (target.pid) {
            if (const auto s = sample_process(*target.pid)) {
                w.key("rss_kib").number(s->rss_kib);
                max_rss = std::max(max_rss, s->rss_kib);
                min_rss = std::min(min_rss, s->rss_kib);
            }
        }
        if (target.metrics_port) {
            const auto body = http_get(*target.metrics_port, "/metrics");
            if (body.ok()) {
                const double outbound =
                    metric_sum(*body, "rivet_outbound_queued_bytes").value_or(0);
                max_outbound = std::max(max_outbound, outbound);
                w.key("server_outbound_queued_bytes").real(outbound);
            }
        }
        w.end_object();
    }
    const double secs = seconds(Clock::now() - start);
    const std::uint64_t produced_in_window = produced.load() - produced_at_start;
    stop.store(true);
    for (std::thread& t : threads) {
        t.join();
    }
    stalled.clear();
    w.end_array();
    w.key("summary").begin_object();
    w.key("seconds").real(secs);
    w.key("produced_records_per_second").real(static_cast<double>(produced_in_window) / secs);
    w.key("final_consumer_lag_records").number(last_lag);
    w.key("max_server_outbound_queued_bytes").real(max_outbound);
    if (max_rss > 0) {
        w.key("server_rss_kib_min").number(min_rss);
        w.key("server_rss_kib_max").number(max_rss);
    }
    w.end_object();
    w.end_object();
    *report.summary += std::format(
        "slow consumer: produced {:.0f} rec/s, consumer paced at {:.0f} rec/s, final lag {} "
        "records; {} stalled readers x {} fetches of {} B: outbound queued max {:.0f} B; "
        "server RSS {} KiB before them, {}..{} KiB after\n",
        static_cast<double>(produced_in_window) / secs, params.consume_rate, last_lag,
        params.stalled_readers, params.stalled_requests, params.stalled_fetch_bytes, max_outbound,
        rss_before, max_rss > 0 ? min_rss : 0, max_rss);
    return {};
}

// ---------------------------------------------------------------- retention

Status run_retention(const Target& target, const Timing& timing, const RetentionParams& params,
                     const Report& report) {
    RIVET_ASSIGN_OR_RETURN(Client admin, connect(target));
    const std::string topic = topic_name("retention", timing.seed, 0);
    RIVET_ASSIGN_OR_RETURN(
        const auto created,
        admin.create_topic(
            topic, 1,
            TopicSettings{.retention_bytes = static_cast<std::int64_t>(params.retention_bytes),
                          .segment_bytes = params.segment_bytes}));
    (void)created;
    JsonWriter& w = *report.json;
    w.begin_object();
    w.key("workload").string("retention_with_readers");
    w.key("parameters").begin_object();
    w.key("payload_bytes").number(std::uint64_t{params.payload_bytes});
    w.key("segment_bytes").number(params.segment_bytes);
    w.key("retention_bytes").number(params.retention_bytes);
    w.key("producers").number(std::uint64_t{params.producers});
    w.key("readers").number(std::uint64_t{params.readers});
    w.end_object();
    w.key("repetitions").begin_array();
    std::vector<double> rates;
    for (int rep = 0; rep < timing.repetitions; ++rep) {
        Window window;
        std::vector<Throughput> produced(params.producers);
        struct ReaderTotals {
            Throughput tp;
            std::uint64_t resets = 0;        // offset_out_of_range: retention passed the reader
            std::uint64_t inconsistent = 0;  // a fetch whose offsets were not contiguous
        };
        std::vector<ReaderTotals> readers(params.readers);
        std::vector<std::thread> threads;
        threads.reserve(params.producers + params.readers);
        for (std::uint32_t p = 0; p < params.producers; ++p) {
            threads.emplace_back([&, p] {
                auto client = connect(target);
                const std::vector<Record> batch(
                    50, Record{.value = payload(params.payload_bytes, timing.seed + p)});
                while (client.ok() && window.phase.load() != kDone) {
                    const auto r = client->publish(topic, 0, batch);
                    if (window.phase.load() != kMeasure) {
                        continue;
                    }
                    if (r.ok()) {
                        produced[p].records += batch.size();
                    } else {
                        ++produced[p].errors;
                    }
                }
            });
        }
        for (std::uint32_t c = 0; c < params.readers; ++c) {
            threads.emplace_back([&, c] {
                auto client = connect(target);
                std::uint64_t offset = 0;
                while (client.ok() && window.phase.load() != kDone) {
                    const auto r = client->fetch(topic, 0, offset, FetchOptions{});
                    const bool counts = window.phase.load() == kMeasure;
                    if (!r.ok()) {
                        if (r.code() == ErrorCode::offset_out_of_range) {
                            const auto start =
                                client->list_offsets(topic, 0, OffsetQuery::earliest());
                            offset = start.ok() ? start->log_start_offset : 0;
                            if (counts) {
                                ++readers[c].resets;
                            }
                        } else if (counts) {
                            ++readers[c].tp.errors;
                            readers[c].tp.first_error = r.error().to_string();
                        }
                        continue;
                    }
                    for (std::size_t i = 0; i < r->messages.size(); ++i) {
                        if (r->messages[i].offset != offset + i && counts) {
                            ++readers[c].inconsistent;
                            break;
                        }
                    }
                    offset = r->next_offset;
                    if (counts) {
                        readers[c].tp.records += r->messages.size();
                    }
                }
            });
        }
        std::optional<ServerWindow> server_window;
        window.run(timing, target, [&](ServerWindow& s) { server_window.emplace(s); });
        for (std::thread& t : threads) {
            t.join();
        }
        const double secs = seconds(window.measure_end - window.measure_start);
        std::uint64_t pub = 0;
        std::uint64_t pub_errors = 0;
        for (const Throughput& t : produced) {
            pub += t.records;
            pub_errors += t.errors;
        }
        ReaderTotals read;
        for (const ReaderTotals& r : readers) {
            read.tp.records += r.tp.records;
            read.tp.errors += r.tp.errors;
            read.resets += r.resets;
            read.inconsistent += r.inconsistent;
            if (read.tp.first_error.empty()) {
                read.tp.first_error = r.tp.first_error;
            }
        }
        rates.push_back(static_cast<double>(pub) / secs);
        w.begin_object();
        w.key("seconds").real(secs);
        w.key("published_records_per_second").real(static_cast<double>(pub) / secs);
        w.key("publish_errors").number(pub_errors);
        w.key("read_records_per_second").real(static_cast<double>(read.tp.records) / secs);
        w.key("reader_errors").number(read.tp.errors);
        if (!read.tp.first_error.empty()) {
            w.key("first_reader_error").string(read.tp.first_error);
        }
        w.key("reader_resets_to_log_start").number(read.resets);
        w.key("fetches_with_non_contiguous_offsets").number(read.inconsistent);
        if (server_window) {
            server_window->write(w);
        }
        w.end_object();
        *report.summary += std::format(
            "retention rep {}: published {:.0f} rec/s, read {:.0f} rec/s, {} resets, {} reader "
            "errors, {} inconsistent fetches, {} segments removed\n",
            rep + 1, static_cast<double>(pub) / secs, static_cast<double>(read.tp.records) / secs,
            read.resets, read.tp.errors, read.inconsistent,
            server_window
                ? server_window->metric_delta("rivet_retention_segments_removed_total").value_or(-1)
                : -1.0);
    }
    w.end_array();
    w.key("summary").begin_object();
    write_stats(w, "published_records_per_second", rates);
    w.end_object();
    w.end_object();
    return {};
}

// ---------------------------------------------------------------- recovery

namespace {

// What rivetd logs once its partitions are open (event=partitions_recovered).
struct RecoveryLogLine {
    std::optional<std::uint64_t> opened{};
    std::optional<std::uint64_t> from_checkpoint{};
    std::optional<std::uint64_t> active_bytes_scanned{};
};

std::optional<std::uint64_t> logfmt_number(std::string_view line, std::string_view key) {
    const std::string needle = " " + std::string(key) + "=";
    const auto at = line.find(needle);
    if (at == std::string_view::npos) {
        return std::nullopt;
    }
    std::uint64_t v = 0;
    const char* begin = line.data() + at + needle.size();
    const char* end = line.data() + line.size();
    const auto [ptr, ec] = std::from_chars(begin, end, v);
    return ec == std::errc() && ptr != begin ? std::optional(v) : std::nullopt;
}

RecoveryLogLine recovery_log_line(const fs::path& log) {
    std::ifstream in(log);
    RecoveryLogLine out;
    for (std::string line; std::getline(in, line);) {
        if (line.find(" event=partitions_recovered") != std::string::npos) {
            out = {.opened = logfmt_number(line, "opened"),
                   .from_checkpoint = logfmt_number(line, "from_checkpoint"),
                   .active_bytes_scanned = logfmt_number(line, "active_bytes_scanned")};
        }
    }
    return out;
}

// The partition's segments as the next startup finds them.
struct ActiveState {
    std::uint64_t log_bytes = 0;  // every segment
    std::size_t segments = 0;
    std::uint64_t active_bytes = 0;  // the last segment
    std::optional<std::uint64_t> checkpoint_durable{};
    std::string checkpoint_problem{};  // why an existing checkpoint is not valid
};

Result<ActiveState> active_state(const fs::path& dir) {
    ActiveState state;
    std::optional<std::uint64_t> active;
    for (const auto& e : fs::directory_iterator(dir)) {
        if (const auto base = storage::parse_segment_file_name(e.path().filename().string())) {
            state.log_bytes += e.file_size();
            ++state.segments;
            active = std::max(active.value_or(*base), *base);
        }
    }
    if (!active.has_value()) {
        return state;
    }
    state.active_bytes = fs::file_size(dir / storage::segment_file_name(*active));
    const fs::path ckp = dir / storage::checkpoint_file_name(*active);
    if (!fs::exists(ckp)) {
        return state;
    }
    RIVET_ASSIGN_OR_RETURN(const Bytes bytes, io::read_file(io::posix_file_system(), ckp,
                                                            storage::kMaxCheckpointBytes));
    const Result<storage::RecoveryCheckpoint> decoded =
        storage::decode_recovery_checkpoint(bytes, *active);
    if (decoded.ok()) {
        state.checkpoint_durable = decoded->durable_size;
    } else {
        state.checkpoint_problem = decoded.error().message();
    }
    return state;
}

// Publishes `bytes` of 1 KiB records in batches of 256.
Status append(Client& client, std::uint64_t bytes, std::uint64_t seed) {
    constexpr std::uint64_t kRecord = 1024;
    constexpr std::uint64_t kPerBatch = 256;
    const std::string value = payload(kRecord, seed);
    for (std::uint64_t written = 0; written < bytes;) {
        const std::uint64_t n = std::min(kPerBatch, (bytes - written + kRecord - 1) / kRecord);
        const std::vector<Record> batch(n, Record{.value = value});
        if (const auto r = client.publish("bench-recovery", 0, batch); !r.ok()) {
            return r.error();
        }
        written += n * kRecord;
    }
    return {};
}

// Long enough for an os-buffered sync (1 s) and then a maintenance pass
// (kRecoveryMaintenance) to write the checkpoint the durable extent calls for.
constexpr auto kSettle = std::chrono::seconds(3);
constexpr std::string_view kRecoveryMaintenance = "1s";

std::string mib_text(std::uint64_t bytes) {
    return std::format("{:.2f} MiB", static_cast<double>(bytes) / (1024.0 * 1024.0));
}

}  // namespace

Status run_recovery(const Timing& timing, const RecoveryParams& params, const Report& report) {
    JsonWriter& w = *report.json;
    const bool kill = params.stop == StopMode::kill;
    const bool checkpoints = !params.checkpoint_bytes.has_value() || *params.checkpoint_bytes > 0;
    for (const std::uint64_t mib : params.log_mib) {
        const fs::path data = params.work_dir / std::format("recovery-{}mib", mib);
        std::error_code ignored;
        fs::remove_all(data, ignored);
        SpawnOptions spawn{.rivetd = params.rivetd, .data_dir = data};
        spawn.settings["log"]["level"] = "info";  // for event=partitions_recovered
        spawn.settings["storage"]["maintenance_interval"] = std::string(kRecoveryMaintenance);
        if (params.checkpoint_bytes) {
            spawn.settings["storage"]["recovery_checkpoint_bytes"] =
                std::to_string(*params.checkpoint_bytes);
        }

        // Prepare: one partition holding `mib` MiB of 1 KiB records.
        RIVET_ASSIGN_OR_RETURN(auto server, SpawnedServer::start(spawn, std::chrono::seconds(60)));
        ClientOptions options;
        options.port = server->port();
        RIVET_ASSIGN_OR_RETURN(Client client, Client::connect(options));
        RIVET_ASSIGN_OR_RETURN(
            const auto created,
            client.create_topic("bench-recovery", 1,
                                TopicSettings{.durability = params.durability,
                                              .segment_bytes = params.segment_mib << 20U}));
        const fs::path partition = data / "topics" / std::to_string(created.topic_id) / "0";
        if (Status written = append(client, mib << 20U, timing.seed); !written.ok()) {
            return with_context(written.error(), "preparing the recovery data directory");
        }
        spawn.create_data_dir = false;

        w.begin_object();
        w.key("workload").string("recovery");
        w.key("parameters").begin_object();
        w.key("log_mib").number(mib);
        w.key("segment_mib").number(params.segment_mib);
        w.key("stop").string(kill ? "kill" : "clean");
        w.key("durability").string(to_string(params.durability));
        w.key("recovery_checkpoint_bytes");
        if (params.checkpoint_bytes) {
            w.number(*params.checkpoint_bytes);
        } else {
            w.string("rivetd default");
        }
        if (kill) {
            w.key("tail_kib").number(params.tail_kib);
            w.key("settle_ms")
                .number(static_cast<std::uint64_t>(std::chrono::milliseconds(kSettle).count()));
        }
        w.key("maintenance_interval").string(kRecoveryMaintenance);
        w.key("indexes").string(params.rebuild_indexes ? "deleted before each start (rebuilt)"
                                                       : "present");
        w.end_object();
        w.key("repetitions").begin_array();
        std::vector<double> times;
        std::vector<double> scanned;
        ActiveState last;
        RecoveryLogLine last_line;
        for (int rep = 0; rep < timing.repetitions; ++rep) {
            if (kill) {
                if (checkpoints) {
                    std::this_thread::sleep_for(kSettle);
                }
                if (Status tail = append(client, params.tail_kib << 10U, timing.seed + 1);
                    !tail.ok()) {
                    return with_context(tail.error(), "appending the tail before the kill");
                }
                client.close();
                RIVET_ASSIGN_OR_RETURN(const int killed,
                                       server->stop(SIGKILL, std::chrono::seconds(30)));
                (void)killed;
            } else {
                client.close();
                if (Status stopped = server->stop_cleanly(std::chrono::seconds(60));
                    !stopped.ok()) {
                    return with_context(stopped.error(), "stopping rivetd cleanly");
                }
            }
            RIVET_ASSIGN_OR_RETURN(const ActiveState state, active_state(partition));
            if (params.rebuild_indexes) {
                for (const auto& e : fs::directory_iterator(partition)) {
                    if (e.path().extension() == ".idx") {
                        fs::remove(e.path(), ignored);
                    }
                }
            }
            server.reset();
            RIVET_ASSIGN_OR_RETURN(server, SpawnedServer::start(spawn, std::chrono::seconds(120)));
            const double ms = duration<double, std::milli>(server->startup_time()).count();
            const RecoveryLogLine line = recovery_log_line(server->log_path());
            times.push_back(ms);
            scanned.push_back(static_cast<double>(line.active_bytes_scanned.value_or(0)));
            w.begin_object();
            w.key("startup_to_ready_ms").real(ms);
            w.key("log_bytes_on_disk").number(state.log_bytes);
            w.key("segments").number(std::uint64_t{state.segments});
            w.key("active_segment_bytes").number(state.active_bytes);
            w.key("checkpoint_durable_size");
            if (state.checkpoint_durable) {
                w.number(*state.checkpoint_durable);
            } else {
                w.null();
            }
            w.key("checkpoint_problem");
            if (state.checkpoint_problem.empty()) {
                w.null();
            } else {
                w.string(state.checkpoint_problem);
            }
            w.key("bytes_after_checkpoint")
                .number(state.active_bytes
                        - state.checkpoint_durable.value_or(std::min<std::uint64_t>(
                            state.active_bytes, storage::kSegmentHeaderSize)));
            const auto json_optional = [&](std::string_view key,
                                           const std::optional<std::uint64_t>& v) {
                w.key(key);
                if (v) {
                    w.number(*v);
                } else {
                    w.null();
                }
            };
            json_optional("partitions_opened", line.opened);
            json_optional("from_checkpoint", line.from_checkpoint);
            json_optional("active_bytes_scanned", line.active_bytes_scanned);
            w.end_object();
            last = state;
            last_line = line;
            options.port = server->port();
            RIVET_ASSIGN_OR_RETURN(client, Client::connect(options));
        }
        w.end_array();
        write_stats(w, "summary_ms", times);
        write_stats(w, "active_bytes_scanned", scanned);
        w.end_object();
        client.close();
        RIVET_TRY(server->stop_cleanly(std::chrono::seconds(60)));

        const Stats s = stats_of(times);
        const Stats b = stats_of(scanned);
        *report.summary += std::format(
            "recovery {:>5} MiB {}, {}, checkpoints {}: startup {:.1f} ms (sd {:.1f}, min {:.1f}, "
            "max {:.1f}); active segment {}, after its checkpoint {}, scanned {} (max {}), "
            "from a checkpoint {}\n",
            mib, to_string(params.durability),
            kill ? std::format("kill after {} KiB", params.tail_kib) : std::string("clean"),
            !params.checkpoint_bytes ? std::string("default")
            : checkpoints            ? std::to_string(*params.checkpoint_bytes)
                                     : std::string("off"),
            s.mean, s.stddev, s.min, s.max, mib_text(last.active_bytes),
            last.checkpoint_durable ? mib_text(last.active_bytes - *last.checkpoint_durable)
                                    : std::string("no checkpoint"),
            mib_text(static_cast<std::uint64_t>(b.mean)),
            mib_text(static_cast<std::uint64_t>(b.max)),
            last_line.from_checkpoint ? std::to_string(*last_line.from_checkpoint)
                                      : std::string("?"));
    }
    return {};
}

}  // namespace rivet::bench

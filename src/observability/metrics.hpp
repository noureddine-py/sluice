#pragma once

// Process metrics with Prometheus text exposition (format 0.0.4).
//
// Hot-path instruments (Counter, Gauge, Histogram) are lock-free atomics
// obtained once and kept by reference; the registry's mutex is taken only to
// create a series or to render. State that already lives elsewhere (partition
// offsets, storage usage, group sizes) is not mirrored into instruments: a
// collector reads it at scrape time, so it costs nothing between scrapes.
//
// Label cardinality is bounded: each metric family accepts at most
// `max_series_per_family` label combinations. Further combinations share one
// overflow series labelled {overflow="true"}, and the overflow is counted in
// rivet_metrics_series_overflow_total, so a label explosion degrades a
// metric instead of exhausting memory.

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace rivet::obs {

using Labels = std::vector<std::pair<std::string, std::string>>;

class Counter {
  public:
    void inc(std::uint64_t n = 1) noexcept { value_.fetch_add(n, std::memory_order_relaxed); }
    [[nodiscard]] std::uint64_t value() const noexcept {
        return value_.load(std::memory_order_relaxed);
    }

  private:
    std::atomic<std::uint64_t> value_{0};
};

class Gauge {
  public:
    void set(std::int64_t v) noexcept { value_.store(v, std::memory_order_relaxed); }
    void add(std::int64_t d) noexcept { value_.fetch_add(d, std::memory_order_relaxed); }
    [[nodiscard]] std::int64_t value() const noexcept {
        return value_.load(std::memory_order_relaxed);
    }

  private:
    std::atomic<std::int64_t> value_{0};
};

// Fixed buckets chosen at creation. Observations are in seconds (or bytes)
// as doubles; the sum is accumulated in nanounits to stay atomic.
class Histogram {
  public:
    explicit Histogram(std::vector<double> upper_bounds);

    void observe(double value) noexcept;

    [[nodiscard]] const std::vector<double>& upper_bounds() const noexcept { return bounds_; }
    // Cumulative counts per bucket, then +Inf.
    [[nodiscard]] std::vector<std::uint64_t> cumulative_counts() const;
    [[nodiscard]] std::uint64_t count() const noexcept {
        return count_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] double sum() const noexcept;

  private:
    std::vector<double> bounds_;
    std::unique_ptr<std::atomic<std::uint64_t>[]> buckets_;  // size bounds_.size() + 1
    std::atomic<std::uint64_t> count_{0};
    std::atomic<std::uint64_t> sum_nano_{0};
};

// Default latency buckets: 100 us to 10 s.
[[nodiscard]] std::vector<double> latency_buckets();

// Used by collectors to emit samples at scrape time.
class MetricsWriter {
  public:
    virtual ~MetricsWriter() = default;
    virtual void gauge(std::string_view name, std::string_view help, const Labels& labels,
                       double value) = 0;
    virtual void counter(std::string_view name, std::string_view help, const Labels& labels,
                         double value) = 0;
    // A histogram a component owns; its buckets, sum and count are read now.
    virtual void histogram(std::string_view name, std::string_view help, const Labels& labels,
                           const Histogram& value) = 0;
};

class MetricsRegistry {
  public:
    explicit MetricsRegistry(std::size_t max_series_per_family = 1000);
    MetricsRegistry(const MetricsRegistry&) = delete;
    MetricsRegistry& operator=(const MetricsRegistry&) = delete;

    // Returns the series for (name, labels), creating it on first use. The
    // reference stays valid for the registry's lifetime. Names must match
    // [a-z_][a-z0-9_]*; the same name must always be used with one type.
    Counter& counter(std::string_view name, std::string_view help, const Labels& labels = {});
    Gauge& gauge(std::string_view name, std::string_view help, const Labels& labels = {});
    Histogram& histogram(std::string_view name, std::string_view help,
                         const std::vector<double>& upper_bounds, const Labels& labels = {});

    using Collector = std::function<void(MetricsWriter&)>;
    void add_collector(Collector collector);

    [[nodiscard]] std::string render_prometheus() const;

  private:
    enum class Type : std::uint8_t { counter, gauge, histogram };
    struct Family {
        Type type = Type::counter;
        std::string help{};
        std::vector<double> bounds{};
        std::map<Labels, std::unique_ptr<Counter>> counters{};
        std::map<Labels, std::unique_ptr<Gauge>> gauges{};
        std::map<Labels, std::unique_ptr<Histogram>> histograms{};
        [[nodiscard]] std::size_t series() const {
            return counters.size() + gauges.size() + histograms.size();
        }
    };

    Family& family(std::string_view name, Type type, std::string_view help);
    // Returns `labels`, or the overflow label set if the family is full.
    [[nodiscard]] Labels admit(Family& f, const Labels& labels, bool exists);

    const std::size_t max_series_;
    mutable std::mutex mu_;
    std::map<std::string, Family, std::less<>> families_;
    std::vector<Collector> collectors_;
    Counter* overflow_ = nullptr;
};

}  // namespace rivet::obs

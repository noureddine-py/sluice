#include "observability/metrics.hpp"

#include <algorithm>
#include <cmath>
#include <format>

#include "base/assert.hpp"

namespace rivet::obs {
namespace {

bool valid_metric_name(std::string_view name) {
    if (name.empty()) {
        return false;
    }
    const bool lead_ok = (name[0] >= 'a' && name[0] <= 'z') || name[0] == '_';
    if (!lead_ok) {
        return false;
    }
    return std::all_of(name.begin(), name.end(), [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_';
    });
}

std::string escape_label(std::string_view v) {
    std::string out;
    out.reserve(v.size());
    for (const char c : v) {
        if (c == '\\') {
            out += "\\\\";
        } else if (c == '"') {
            out += "\\\"";
        } else if (c == '\n') {
            out += "\\n";
        } else {
            out += c;
        }
    }
    return out;
}

std::string render_labels(const Labels& labels, std::string_view extra_key = {},
                          std::string_view extra_value = {}) {
    if (labels.empty() && extra_key.empty()) {
        return {};
    }
    std::string out = "{";
    bool first = true;
    for (const auto& [k, v] : labels) {
        out += std::format("{}{}=\"{}\"", first ? "" : ",", k, escape_label(v));
        first = false;
    }
    if (!extra_key.empty()) {
        out += std::format("{}{}=\"{}\"", first ? "" : ",", extra_key, extra_value);
    }
    out += "}";
    return out;
}

std::string format_number(double v) {
    if (std::isinf(v)) {
        return v > 0 ? "+Inf" : "-Inf";
    }
    if (v == std::floor(v) && std::fabs(v) < 1e15) {
        return std::format("{}", static_cast<std::int64_t>(v));
    }
    return std::format("{}", v);
}

// The _bucket, _sum and _count samples of one histogram series.
void append_histogram(std::string& out, std::string_view name, const Labels& labels,
                      const Histogram& h) {
    const std::vector<std::uint64_t> counts = h.cumulative_counts();
    for (std::size_t i = 0; i < h.upper_bounds().size(); ++i) {
        out +=
            std::format("{}_bucket{} {}\n", name,
                        render_labels(labels, "le", format_number(h.upper_bounds()[i])), counts[i]);
    }
    out +=
        std::format("{}_bucket{} {}\n", name, render_labels(labels, "le", "+Inf"), counts.back());
    out += std::format("{}_sum{} {}\n", name, render_labels(labels), format_number(h.sum()));
    out += std::format("{}_count{} {}\n", name, render_labels(labels), h.count());
}

class TextWriter final : public MetricsWriter {
  public:
    explicit TextWriter(std::string& out) : out_(out) {}

    void gauge(std::string_view name, std::string_view help, const Labels& labels,
               double value) override {
        write(name, "gauge", help, labels, value);
    }
    void counter(std::string_view name, std::string_view help, const Labels& labels,
                 double value) override {
        write(name, "counter", help, labels, value);
    }
    void histogram(std::string_view name, std::string_view help, const Labels& labels,
                   const Histogram& value) override {
        header(name, "histogram", help);
        append_histogram(out_, name, labels, value);
    }

  private:
    // Collectors emit every sample of a family together; the header is
    // written once per family.
    void header(std::string_view name, std::string_view type, std::string_view help) {
        if (name != last_family_) {
            out_ += std::format("# HELP {} {}\n# TYPE {} {}\n", name, help, name, type);
            last_family_ = std::string(name);
        }
    }
    void write(std::string_view name, std::string_view type, std::string_view help,
               const Labels& labels, double value) {
        header(name, type, help);
        out_ += std::format("{}{} {}\n", name, render_labels(labels), format_number(value));
    }

    std::string& out_;
    std::string last_family_;
};

}  // namespace

Histogram::Histogram(std::vector<double> upper_bounds)
    : bounds_(std::move(upper_bounds)),
      buckets_(std::make_unique<std::atomic<std::uint64_t>[]>(bounds_.size() + 1)) {
    RIVET_ASSERT(std::is_sorted(bounds_.begin(), bounds_.end()),
                 "histogram bounds must be ascending");
}

void Histogram::observe(double value) noexcept {
    const auto it = std::lower_bound(bounds_.begin(), bounds_.end(), value);
    buckets_[static_cast<std::size_t>(it - bounds_.begin())].fetch_add(1,
                                                                       std::memory_order_relaxed);
    count_.fetch_add(1, std::memory_order_relaxed);
    if (value > 0) {
        sum_nano_.fetch_add(static_cast<std::uint64_t>(value * 1e9), std::memory_order_relaxed);
    }
}

std::vector<std::uint64_t> Histogram::cumulative_counts() const {
    std::vector<std::uint64_t> out(bounds_.size() + 1);
    std::uint64_t running = 0;
    for (std::size_t i = 0; i <= bounds_.size(); ++i) {
        running += buckets_[i].load(std::memory_order_relaxed);
        out[i] = running;
    }
    return out;
}

double Histogram::sum() const noexcept {
    return static_cast<double>(sum_nano_.load(std::memory_order_relaxed)) / 1e9;
}

std::vector<double> latency_buckets() {
    return {0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025,
            0.05,   0.1,     0.25,   0.5,   1.0,    2.5,   5.0,  10.0};
}

MetricsRegistry::MetricsRegistry(std::size_t max_series_per_family)
    : max_series_(std::max<std::size_t>(max_series_per_family, 1)) {
    overflow_ = &counter("rivet_metrics_series_overflow_total",
                         "Label combinations folded into an overflow series");
}

MetricsRegistry::Family& MetricsRegistry::family(std::string_view name, Type type,
                                                 std::string_view help) {
    RIVET_ASSERT(valid_metric_name(name), "invalid metric name");
    auto it = families_.find(name);
    if (it == families_.end()) {
        it = families_.emplace(std::string(name), Family{.type = type, .help = std::string(help)})
                 .first;
    }
    RIVET_ASSERT(it->second.type == type, "metric name reused with a different type");
    return it->second;
}

Labels MetricsRegistry::admit(Family& f, const Labels& labels, bool exists) {
    if (exists || f.series() < max_series_) {
        return labels;
    }
    if (overflow_ != nullptr) {
        overflow_->inc();
    }
    return Labels{{"overflow", "true"}};
}

Counter& MetricsRegistry::counter(std::string_view name, std::string_view help,
                                  const Labels& labels) {
    const std::scoped_lock lock(mu_);
    Family& f = family(name, Type::counter, help);
    const Labels key = admit(f, labels, f.counters.contains(labels));
    auto& slot = f.counters[key];
    if (!slot) {
        slot = std::make_unique<Counter>();
    }
    return *slot;
}

Gauge& MetricsRegistry::gauge(std::string_view name, std::string_view help, const Labels& labels) {
    const std::scoped_lock lock(mu_);
    Family& f = family(name, Type::gauge, help);
    const Labels key = admit(f, labels, f.gauges.contains(labels));
    auto& slot = f.gauges[key];
    if (!slot) {
        slot = std::make_unique<Gauge>();
    }
    return *slot;
}

Histogram& MetricsRegistry::histogram(std::string_view name, std::string_view help,
                                      const std::vector<double>& upper_bounds,
                                      const Labels& labels) {
    const std::scoped_lock lock(mu_);
    Family& f = family(name, Type::histogram, help);
    if (f.bounds.empty()) {
        f.bounds = upper_bounds;
    }
    const Labels key = admit(f, labels, f.histograms.contains(labels));
    auto& slot = f.histograms[key];
    if (!slot) {
        slot = std::make_unique<Histogram>(f.bounds);
    }
    return *slot;
}

void MetricsRegistry::add_collector(Collector collector) {
    const std::scoped_lock lock(mu_);
    collectors_.push_back(std::move(collector));
}

std::string MetricsRegistry::render_prometheus() const {
    std::string out;
    std::vector<Collector> collectors;
    {
        const std::scoped_lock lock(mu_);
        for (const auto& [name, f] : families_) {
            const char* type = f.type == Type::counter ? "counter"
                               : f.type == Type::gauge ? "gauge"
                                                       : "histogram";
            out += std::format("# HELP {} {}\n# TYPE {} {}\n", name, f.help, name, type);
            for (const auto& [labels, c] : f.counters) {
                out += std::format("{}{} {}\n", name, render_labels(labels), c->value());
            }
            for (const auto& [labels, g] : f.gauges) {
                out += std::format("{}{} {}\n", name, render_labels(labels), g->value());
            }
            for (const auto& [labels, h] : f.histograms) {
                append_histogram(out, name, labels, *h);
            }
        }
        collectors = collectors_;
    }
    // Collectors run without the registry lock: they read other components'
    // state, which takes those components' own locks.
    TextWriter writer(out);
    for (const Collector& c : collectors) {
        c(writer);
    }
    return out;
}

}  // namespace rivet::obs

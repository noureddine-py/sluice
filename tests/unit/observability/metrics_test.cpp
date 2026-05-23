#include "observability/metrics.hpp"

#include <thread>

#include <gtest/gtest.h>

namespace rivet::obs {
namespace {

bool contains(const std::string& haystack, const std::string& needle) {
    return haystack.find(needle) != std::string::npos;
}

TEST(Metrics, CountersAndGaugesRender) {
    MetricsRegistry r;
    Counter& ok = r.counter("rivet_requests_total", "Requests handled",
                            {{"type", "publish"}, {"code", "ok"}});
    ok.inc();
    ok.inc(2);
    EXPECT_EQ(&r.counter("rivet_requests_total", "Requests handled",
                         {{"type", "publish"}, {"code", "ok"}}),
              &ok)
        << "the same labels return the same series";
    r.gauge("rivet_connections_active", "Open connections").set(5);
    const std::string text = r.render_prometheus();
    EXPECT_TRUE(contains(text, "# TYPE rivet_requests_total counter\n"));
    EXPECT_TRUE(contains(text, "rivet_requests_total{type=\"publish\",code=\"ok\"} 3\n"));
    EXPECT_TRUE(contains(text, "# HELP rivet_connections_active Open connections\n"));
    EXPECT_TRUE(contains(text, "rivet_connections_active 5\n"));
}

TEST(Metrics, HistogramBucketsAreCumulative) {
    MetricsRegistry r;
    Histogram& h = r.histogram("rivet_request_duration_seconds", "Latency", {0.001, 0.01, 0.1},
                               {{"type", "fetch"}});
    h.observe(0.0005);
    h.observe(0.001);  // le is inclusive
    h.observe(0.05);
    h.observe(3.0);
    EXPECT_EQ(h.count(), 4U);
    EXPECT_NEAR(h.sum(), 3.0515, 1e-6);
    const std::string text = r.render_prometheus();
    EXPECT_TRUE(
        contains(text, "rivet_request_duration_seconds_bucket{type=\"fetch\",le=\"0.001\"} 2\n"));
    EXPECT_TRUE(
        contains(text, "rivet_request_duration_seconds_bucket{type=\"fetch\",le=\"0.1\"} 3\n"));
    EXPECT_TRUE(
        contains(text, "rivet_request_duration_seconds_bucket{type=\"fetch\",le=\"+Inf\"} 4\n"));
    EXPECT_TRUE(contains(text, "rivet_request_duration_seconds_count{type=\"fetch\"} 4\n"));
}

TEST(Metrics, CollectorsWriteHistogramsTheyOwn) {
    MetricsRegistry registry;
    Histogram fast({0.01, 0.1});
    Histogram slow({0.01, 0.1});
    fast.observe(0.005);
    slow.observe(0.05);
    slow.observe(5.0);
    registry.add_collector([&](MetricsWriter& w) {
        w.histogram("x_seconds", "x", {{"kind", "fast"}}, fast);
        w.histogram("x_seconds", "x", {{"kind", "slow"}}, slow);
    });
    const std::string text = registry.render_prometheus();
    EXPECT_EQ(text.find("# TYPE x_seconds histogram\n"), text.rfind("# TYPE x_seconds histogram\n"))
        << "one header for the family";
    EXPECT_NE(text.find("# TYPE x_seconds histogram\n"), std::string::npos) << text;
    EXPECT_NE(text.find("x_seconds_bucket{kind=\"fast\",le=\"0.01\"} 1\n"), std::string::npos)
        << text;
    EXPECT_NE(text.find("x_seconds_bucket{kind=\"slow\",le=\"0.1\"} 1\n"), std::string::npos);
    EXPECT_NE(text.find("x_seconds_bucket{kind=\"slow\",le=\"+Inf\"} 2\n"), std::string::npos);
    EXPECT_NE(text.find("x_seconds_count{kind=\"slow\"} 2\n"), std::string::npos);
    EXPECT_NE(text.find("x_seconds_sum{kind=\"fast\"} 0.005\n"), std::string::npos);
}

TEST(Metrics, LabelCardinalityIsBounded) {
    MetricsRegistry r(3);
    for (int i = 0; i < 10; ++i) {
        r.counter("rivet_things_total", "x", {{"id", std::to_string(i)}}).inc();
    }
    const std::string text = r.render_prometheus();
    EXPECT_TRUE(contains(text, "rivet_things_total{id=\"2\"} 1\n"));
    EXPECT_FALSE(contains(text, "id=\"3\""));
    EXPECT_TRUE(contains(text, "rivet_things_total{overflow=\"true\"} 7\n"));
    EXPECT_TRUE(contains(text, "rivet_metrics_series_overflow_total 7\n"));
}

TEST(Metrics, LabelValuesAreEscaped) {
    MetricsRegistry r;
    r.gauge("rivet_x", "x", {{"name", "a\"b\\c\nd"}}).set(1);
    EXPECT_TRUE(contains(r.render_prometheus(), R"(rivet_x{name="a\"b\\c\nd"} 1)"));
}

TEST(Metrics, CollectorsEmitAtScrapeTime) {
    MetricsRegistry r;
    int value = 1;
    r.add_collector([&](MetricsWriter& w) {
        w.gauge("rivet_partition_high_watermark", "HWM", {{"topic", "a"}}, value);
        w.gauge("rivet_partition_high_watermark", "HWM", {{"topic", "b"}}, value * 2);
    });
    value = 21;
    const std::string text = r.render_prometheus();
    EXPECT_TRUE(contains(text, "rivet_partition_high_watermark{topic=\"a\"} 21\n"));
    EXPECT_TRUE(contains(text, "rivet_partition_high_watermark{topic=\"b\"} 42\n"));
    EXPECT_EQ(text.find("# TYPE rivet_partition_high_watermark gauge"),
              text.rfind("# TYPE rivet_partition_high_watermark gauge"))
        << "one header per family";
}

TEST(Metrics, ConcurrentIncrementsAreNotLost) {
    MetricsRegistry r;
    Counter& c = r.counter("rivet_c_total", "c");
    Histogram& h = r.histogram("rivet_h", "h", latency_buckets());
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < 10'000; ++i) {
                c.inc();
                h.observe(0.002);
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    EXPECT_EQ(c.value(), 80'000U);
    EXPECT_EQ(h.count(), 80'000U);
    EXPECT_EQ(h.cumulative_counts().back(), 80'000U);
}

}  // namespace
}  // namespace rivet::obs

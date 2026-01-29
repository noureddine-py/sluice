#pragma once

// Per-principal quotas: a publish byte rate and a connection cap
// (docs/security/threat-model.md, "Denial of service").
//
// Publish rate: one token bucket per principal, shared by all of its
// connections, refilled at publish_bytes_per_second up to
// publish_burst_bytes. A publish that the bucket cannot cover is delayed
// until it can, holding its in-flight slot (so the connection slows down
// rather than queueing more), provided the delay is at most
// max_publish_delay; beyond that it fails at once with throttled and is not
// charged. A batch larger than the burst is admitted once the bucket is full,
// so no batch is refused merely for its size.
//
// Thread-safe: `mu_` guards the per-principal state; it is never held while
// waiting.

#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <string_view>

#include <rivet/error.hpp>

#include "base/clock.hpp"

namespace rivet::server {

struct QuotaConfig {
    std::uint64_t publish_bytes_per_second = 0;  // 0: unlimited
    std::uint64_t publish_burst_bytes = 16U << 20U;
    std::chrono::milliseconds max_publish_delay{1'000};
    std::size_t max_connections_per_principal = 0;  // 0: unlimited

    [[nodiscard]] Status validate() const;
};

class QuotaManager {
  public:
    QuotaManager(const QuotaConfig& config, const Clock& clock);

    // Registers a connection of `principal`; false, registering nothing, if
    // it already has max_connections_per_principal.
    [[nodiscard]] bool add_connection(std::string_view principal);
    void remove_connection(std::string_view principal);

    // How long to hold a publish of `bytes` before running it: zero when the
    // bucket covers it, throttled when the wait would exceed
    // max_publish_delay.
    [[nodiscard]] Result<std::chrono::nanoseconds> admit_publish(std::string_view principal,
                                                                 std::uint64_t bytes);

  private:
    struct Bucket {
        double tokens = 0;  // may go negative while a delayed publish is owed
        MonoTime refilled{};
    };

    const QuotaConfig config_;
    const Clock& clock_;
    std::mutex mu_;
    std::map<std::string, std::size_t, std::less<>> connections_;
    std::map<std::string, Bucket, std::less<>> buckets_;
};

}  // namespace rivet::server

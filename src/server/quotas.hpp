#pragma once

// Quotas (ADR 0008, docs/security/threat-model.md section 8): publish and
// fetch byte rates per principal and per topic, and a connection cap per
// principal.
//
// Every rate is a token bucket, refilled at its rate up to its burst. A
// principal's limit for a direction comes from the policy's most specific
// principal rule, else from the server-wide default for that direction; a
// topic's limit comes from the policy alone (quota_policy.hpp). Each
// principal and each topic has its own buckets. The dispatcher asks for
// admission after authorization, so a request can spend only quota that its
// principal may use: nobody drains a topic's bucket with publishes the topic
// would refuse.
//
// Publish: a publish must fit its principal's bucket and its topic's
// bucket. When either cannot cover it, it is delayed until both can,
// holding its in-flight slot (so the connection slows down rather than
// queueing more), provided the delay is at most max_publish_delay; beyond
// that it fails at once with throttled, charged to neither bucket. A batch
// larger than a burst is admitted once that bucket is full, so no batch is
// refused merely for its size.
//
// Fetch: a fetch is never refused, because a refused fetch is retried at
// once and costs more than it saves. While a bucket is in debt the fetch
// waits, at most max_fetch_delay, and its byte budget is then cut to what the
// buckets hold; a fetch still returns at least its first batch (delivery.md
// section 11), so consumers always progress. The bytes actually sent are
// charged afterwards and may leave a debt for the next fetch to wait out.
// Over time a consumer receives about its rate plus at most one batch per
// fetch.
//
// Buckets are created on first use and dropped once full again, since a full
// bucket is the same as a new one, so their number stays bounded by the
// principals and topics in active use.
//
// Thread-safe: `mu_` guards all state; it is never held while waiting.

#include <array>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "server/quota_policy.hpp"

namespace rivet::server {

struct QuotaConfig {
    // Defaults for principals that no policy rule names; 0: unlimited.
    std::uint64_t publish_bytes_per_second = 0;
    std::uint64_t publish_burst_bytes = 16U << 20U;
    std::chrono::milliseconds max_publish_delay{1'000};
    std::uint64_t fetch_bytes_per_second = 0;
    std::uint64_t fetch_burst_bytes = 16U << 20U;
    std::chrono::milliseconds max_fetch_delay{1'000};
    std::size_t max_connections_per_principal = 0;  // 0: unlimited
    // Per-topic limits and per-principal overrides; replaceable at run time.
    QuotaPolicy policy{};

    [[nodiscard]] Status validate() const;
};

struct FetchAdmission {
    std::chrono::nanoseconds delay{};
    // The byte budget the fetch may use once the delay is over; nullopt when
    // no limit applies to it.
    std::optional<std::uint32_t> max_bytes{};
};

struct QuotaStats {
    std::uint64_t publishes_delayed = 0;
    std::uint64_t publishes_throttled_by_principal = 0;
    std::uint64_t publishes_throttled_by_topic = 0;
    std::uint64_t fetches_delayed = 0;
    std::uint64_t fetches_cut = 0;  // budget reduced below what the client asked for
    std::chrono::nanoseconds publish_delay{};
    std::chrono::nanoseconds fetch_delay{};
    std::size_t policy_rules = 0;
    std::size_t buckets = 0;
};

class QuotaManager {
  public:
    QuotaManager(const QuotaConfig& config, const Clock& clock);

    // Registers a connection of `principal`; false, registering nothing, if
    // it already has max_connections_per_principal.
    [[nodiscard]] bool add_connection(std::string_view principal);
    void remove_connection(std::string_view principal);

    // How long to hold a publish of `bytes` to `topic` before running it:
    // zero when both buckets cover it, throttled when the wait would exceed
    // max_publish_delay.
    [[nodiscard]] Result<std::chrono::nanoseconds> admit_publish(std::string_view principal,
                                                                 std::string_view topic,
                                                                 std::uint64_t bytes);

    // How long to hold a fetch from `topic`, and the budget it may use then.
    // `requested` is the client's budget; the result never exceeds it.
    [[nodiscard]] FetchAdmission admit_fetch(std::string_view principal, std::string_view topic,
                                             std::uint32_t requested);
    // Charges the bytes a fetch sent.
    void charge_fetch(std::string_view principal, std::string_view topic, std::uint64_t bytes);

    // Installs a new policy. Buckets keep their tokens, capped at the new
    // bursts; names the policy no longer limits stop being charged.
    void replace_policy(QuotaPolicy policy);

    [[nodiscard]] QuotaStats stats() const;

  private:
    struct Bucket {
        double tokens = 0;  // negative while a debt is owed
        MonoTime refilled{};
    };
    using BucketMap = std::map<std::string, Bucket, std::less<>>;
    // One bucket of one request: where it is, its limit and whose it is.
    struct Part {
        Bucket* bucket = nullptr;
        QuotaLimit limit{};
        QuotaScope scope{};
    };
    struct Parts {
        std::array<Part, 2> items{};
        std::size_t size = 0;

        [[nodiscard]] auto begin() { return items.begin(); }
        [[nodiscard]] auto end() { return items.begin() + static_cast<std::ptrdiff_t>(size); }
    };

    [[nodiscard]] static std::size_t slot(QuotaScope scope, QuotaDirection direction) noexcept {
        return (static_cast<std::size_t>(scope) * 2) + static_cast<std::size_t>(direction);
    }
    [[nodiscard]] std::optional<QuotaLimit> limit_for(QuotaScope scope, QuotaDirection direction,
                                                      std::string_view name) const;
    // The refilled buckets of the principal and the topic that have a limit
    // for `direction`. Callers hold mu_.
    [[nodiscard]] Parts parts_for(QuotaDirection direction, std::string_view principal,
                                  std::string_view topic, MonoTime now);
    void prune(std::size_t index, MonoTime now);

    const QuotaConfig config_;
    const Clock& clock_;
    mutable std::mutex mu_;
    QuotaPolicy policy_;
    std::map<std::string, std::size_t, std::less<>> connections_;
    std::array<BucketMap, 4> buckets_{};
    std::array<std::size_t, 4> prune_above_{};
    QuotaStats stats_{};
};

}  // namespace rivet::server

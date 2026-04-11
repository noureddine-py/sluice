#include "server/quotas.hpp"

#include <algorithm>
#include <limits>

#include "base/try.hpp"

namespace rivet::server {
namespace {

using Seconds = std::chrono::duration<double>;

// Sweeps for full buckets start once a map holds this many entries.
constexpr std::size_t kPruneAbove = 1024;

void refill(double& tokens, MonoTime& refilled, const QuotaLimit& limit, MonoTime now) {
    const double elapsed = std::max(0.0, Seconds(now - refilled).count());
    tokens = std::min(static_cast<double>(limit.burst_bytes),
                      tokens + (elapsed * static_cast<double>(limit.bytes_per_second)));
    refilled = now;
}

std::chrono::nanoseconds to_nanoseconds(double seconds) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Seconds(seconds));
}

}  // namespace

Status QuotaConfig::validate() const {
    if (publish_bytes_per_second > 0 && publish_burst_bytes == 0) {
        return make_error(ErrorCode::invalid_argument,
                          "publish_burst_bytes must be positive when a publish rate is set");
    }
    if (fetch_bytes_per_second > 0 && fetch_burst_bytes == 0) {
        return make_error(ErrorCode::invalid_argument,
                          "fetch_burst_bytes must be positive when a fetch rate is set");
    }
    for (const std::uint64_t value : {publish_bytes_per_second, publish_burst_bytes,
                                      fetch_bytes_per_second, fetch_burst_bytes}) {
        if (value > kMaxQuotaBytes) {
            return make_error(ErrorCode::invalid_argument,
                              "quota rates and bursts are at most {} bytes", kMaxQuotaBytes);
        }
    }
    if (max_publish_delay < std::chrono::milliseconds::zero()
        || max_fetch_delay < std::chrono::milliseconds::zero()) {
        return make_error(ErrorCode::invalid_argument,
                          "max_publish_delay and max_fetch_delay must not be negative");
    }
    return {};
}

QuotaManager::QuotaManager(const QuotaConfig& config, const Clock& clock)
    : config_(config), clock_(clock), policy_(config.policy) {
    prune_above_.fill(kPruneAbove);
    stats_.policy_rules = policy_.rules();
}

bool QuotaManager::add_connection(std::string_view principal) {
    const std::scoped_lock lock(mu_);
    auto [it, inserted] = connections_.try_emplace(std::string(principal), 0);
    if (config_.max_connections_per_principal != 0
        && it->second >= config_.max_connections_per_principal) {
        return false;
    }
    ++it->second;
    return true;
}

void QuotaManager::remove_connection(std::string_view principal) {
    const std::scoped_lock lock(mu_);
    const auto it = connections_.find(principal);
    if (it == connections_.end()) {
        return;
    }
    if (--it->second == 0) {
        connections_.erase(it);
    }
}

std::optional<QuotaLimit> QuotaManager::limit_for(QuotaScope scope, QuotaDirection direction,
                                                  std::string_view name) const {
    if (std::optional<QuotaLimit> rule = policy_.limit(scope, direction, name)) {
        return rule;
    }
    if (scope == QuotaScope::topic) {
        return std::nullopt;
    }
    const bool publish = direction == QuotaDirection::publish;
    const std::uint64_t rate =
        publish ? config_.publish_bytes_per_second : config_.fetch_bytes_per_second;
    if (rate == 0) {
        return std::nullopt;
    }
    return QuotaLimit{
        .bytes_per_second = rate,
        .burst_bytes = publish ? config_.publish_burst_bytes : config_.fetch_burst_bytes};
}

QuotaManager::Parts QuotaManager::parts_for(QuotaDirection direction, std::string_view principal,
                                            std::string_view topic, MonoTime now) {
    Parts parts;
    for (const auto& [scope, name] :
         {std::pair{QuotaScope::principal, principal}, std::pair{QuotaScope::topic, topic}}) {
        const std::optional<QuotaLimit> limit = limit_for(scope, direction, name);
        if (!limit) {
            continue;
        }
        const std::size_t index = slot(scope, direction);
        BucketMap& map = buckets_.at(index);
        auto it = map.find(name);
        if (it == map.end()) {
            if (map.size() >= prune_above_.at(index)) {
                prune(index, now);
            }
            // A new bucket starts full.
            it = map.emplace(
                        std::string(name),
                        Bucket{.tokens = static_cast<double>(limit->burst_bytes), .refilled = now})
                     .first;
        }
        refill(it->second.tokens, it->second.refilled, *limit, now);
        parts.items.at(parts.size++) = Part{.bucket = &it->second, .limit = *limit, .scope = scope};
    }
    return parts;
}

void QuotaManager::prune(std::size_t index, MonoTime now) {
    BucketMap& map = buckets_.at(index);
    const auto scope = static_cast<QuotaScope>(index / 2);
    const auto direction = static_cast<QuotaDirection>(index % 2);
    std::erase_if(map, [&](auto& entry) {
        const std::optional<QuotaLimit> limit = limit_for(scope, direction, entry.first);
        if (!limit) {
            return true;
        }
        refill(entry.second.tokens, entry.second.refilled, *limit, now);
        return entry.second.tokens >= static_cast<double>(limit->burst_bytes);
    });
    // Sweep again only after the map has doubled, so the cost per new
    // bucket stays constant even when every bucket is busy.
    prune_above_.at(index) = std::max(kPruneAbove, map.size() * 2);
}

Result<std::chrono::nanoseconds> QuotaManager::admit_publish(std::string_view principal,
                                                             std::string_view topic,
                                                             std::uint64_t bytes) {
    const MonoTime now = clock_.now();
    const std::scoped_lock lock(mu_);
    Parts parts = parts_for(QuotaDirection::publish, principal, topic, now);
    const auto wanted = static_cast<double>(bytes);
    double wait = 0;
    const Part* binding = nullptr;
    for (const Part& part : parts) {
        // A batch larger than the burst can never be covered outright; it
        // waits for a full bucket instead.
        const double needed = std::min(wanted, static_cast<double>(part.limit.burst_bytes));
        if (part.bucket->tokens >= needed) {
            continue;
        }
        const double w =
            (needed - part.bucket->tokens) / static_cast<double>(part.limit.bytes_per_second);
        if (binding == nullptr || w > wait) {
            wait = w;
            binding = &part;
        }
    }
    if (binding != nullptr && Seconds(wait) > config_.max_publish_delay) {
        const bool by_topic = binding->scope == QuotaScope::topic;
        ++(by_topic ? stats_.publishes_throttled_by_topic
                    : stats_.publishes_throttled_by_principal);
        return make_error(
            ErrorCode::throttled, "{} {} is over its publish quota of {} bytes/s; retry in {} ms",
            to_string(binding->scope), by_topic ? topic : principal,
            binding->limit.bytes_per_second,
            std::chrono::duration_cast<std::chrono::milliseconds>(Seconds(wait)).count());
    }
    for (const Part& part : parts) {
        part.bucket->tokens -= wanted;
    }
    const std::chrono::nanoseconds delay = to_nanoseconds(wait);
    if (delay > std::chrono::nanoseconds::zero()) {
        ++stats_.publishes_delayed;
        stats_.publish_delay += delay;
    }
    return delay;
}

FetchAdmission QuotaManager::admit_fetch(std::string_view principal, std::string_view topic,
                                         std::uint32_t requested) {
    const MonoTime now = clock_.now();
    const std::scoped_lock lock(mu_);
    Parts parts = parts_for(QuotaDirection::fetch, principal, topic, now);
    if (parts.size == 0) {
        return {};
    }
    // Wait until every bucket is out of debt, or for the longest wait allowed.
    double wait = 0;
    for (const Part& part : parts) {
        if (part.bucket->tokens < 0) {
            wait = std::max(
                wait, -part.bucket->tokens / static_cast<double>(part.limit.bytes_per_second));
        }
    }
    wait = std::min(wait, Seconds(config_.max_fetch_delay).count());
    // What the buckets will hold when the wait is over.
    double available = std::numeric_limits<double>::infinity();
    for (const Part& part : parts) {
        const double rate = static_cast<double>(part.limit.bytes_per_second);
        available = std::min(available, std::min(static_cast<double>(part.limit.burst_bytes),
                                                 part.bucket->tokens + (wait * rate)));
    }
    // A budget below the first batch still returns that batch.
    const std::uint32_t budget =
        available >= static_cast<double>(requested)
            ? requested
            : std::max<std::uint32_t>(1, static_cast<std::uint32_t>(std::max(0.0, available)));
    FetchAdmission admission{.delay = to_nanoseconds(wait), .max_bytes = budget};
    if (admission.delay > std::chrono::nanoseconds::zero()) {
        ++stats_.fetches_delayed;
        stats_.fetch_delay += admission.delay;
    }
    if (budget < requested) {
        ++stats_.fetches_cut;
    }
    return admission;
}

void QuotaManager::charge_fetch(std::string_view principal, std::string_view topic,
                                std::uint64_t bytes) {
    const MonoTime now = clock_.now();
    const std::scoped_lock lock(mu_);
    for (const Part& part : parts_for(QuotaDirection::fetch, principal, topic, now)) {
        part.bucket->tokens -= static_cast<double>(bytes);
    }
}

void QuotaManager::replace_policy(QuotaPolicy policy) {
    const std::scoped_lock lock(mu_);
    policy_ = std::move(policy);
    stats_.policy_rules = policy_.rules();
}

QuotaStats QuotaManager::stats() const {
    const std::scoped_lock lock(mu_);
    QuotaStats s = stats_;
    s.buckets = 0;
    for (const BucketMap& map : buckets_) {
        s.buckets += map.size();
    }
    return s;
}

}  // namespace rivet::server

#include "server/quotas.hpp"

#include <algorithm>

#include "base/try.hpp"

namespace rivet::server {

Status QuotaConfig::validate() const {
    if (publish_bytes_per_second > 0 && publish_burst_bytes == 0) {
        return make_error(ErrorCode::invalid_argument,
                          "publish_burst_bytes must be positive when a publish rate is set");
    }
    if (max_publish_delay < std::chrono::milliseconds::zero()) {
        return make_error(ErrorCode::invalid_argument, "max_publish_delay must not be negative");
    }
    return {};
}

QuotaManager::QuotaManager(const QuotaConfig& config, const Clock& clock)
    : config_(config), clock_(clock) {}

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

Result<std::chrono::nanoseconds> QuotaManager::admit_publish(std::string_view principal,
                                                             std::uint64_t bytes) {
    if (config_.publish_bytes_per_second == 0) {
        return std::chrono::nanoseconds::zero();
    }
    const auto rate = static_cast<double>(config_.publish_bytes_per_second);
    const auto burst = static_cast<double>(config_.publish_burst_bytes);
    const MonoTime now = clock_.now();
    const std::scoped_lock lock(mu_);
    auto [it, inserted] = buckets_.try_emplace(std::string(principal));
    Bucket& bucket = it->second;
    if (inserted) {
        bucket = Bucket{.tokens = burst, .refilled = now};
    }
    const double elapsed = std::chrono::duration<double>(now - bucket.refilled).count();
    bucket.tokens = std::min(burst, bucket.tokens + elapsed * rate);
    bucket.refilled = now;

    const auto wanted = static_cast<double>(bytes);
    // A batch larger than the burst can never be covered outright; it waits
    // for a full bucket instead.
    const double needed = std::min(wanted, burst);
    if (bucket.tokens >= needed) {
        bucket.tokens -= wanted;
        return std::chrono::nanoseconds::zero();
    }
    const std::chrono::duration<double> wait((needed - bucket.tokens) / rate);
    if (wait > config_.max_publish_delay) {
        return make_error(ErrorCode::throttled,
                          "principal {} is over its publish quota of {} bytes/s; retry in {} ms",
                          principal, config_.publish_bytes_per_second,
                          std::chrono::duration_cast<std::chrono::milliseconds>(wait).count());
    }
    bucket.tokens -= wanted;
    return std::chrono::duration_cast<std::chrono::nanoseconds>(wait);
}

}  // namespace rivet::server

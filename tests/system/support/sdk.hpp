#pragma once

// The client SDK (include/rivet) against a RivetdProcess: what the
// acceptance tests do over the wire, through the same library applications
// use. Deadlines are shorter than the SDK defaults, so a server that died
// fails a test promptly instead of holding it until ctest's timeout.

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <rivet/client.hpp>

namespace rivet::test {

inline constexpr std::chrono::milliseconds kRequestTimeout{10'000};
inline constexpr std::chrono::milliseconds kSessionTimeout{30'000};

// One record as a consumer sees it.
struct ConsumedRecord {
    std::uint64_t offset = 0;
    std::string value;

    friend bool operator==(const ConsumedRecord&, const ConsumedRecord&) = default;
};

[[nodiscard]] ClientOptions client_options(std::uint16_t port,
                                           std::optional<std::string> token = std::nullopt);
[[nodiscard]] Result<Client> connect(std::uint16_t port,
                                     std::optional<std::string> token = std::nullopt);

// One record per value, published as one batch.
[[nodiscard]] Result<PublishResult> publish(Client& client, std::string_view topic,
                                            std::uint32_t partition,
                                            const std::vector<std::string>& values);

// Every record in [from, high watermark), following next offsets.
[[nodiscard]] Result<std::vector<ConsumedRecord>> read_all(Client& client, std::string_view topic,
                                                           std::uint32_t partition,
                                                           std::uint64_t from = 0);

// Joins `group` as a new member subscribed to `topics`.
[[nodiscard]] Result<GroupMembership> join(Client& client, std::string_view group,
                                           const std::vector<std::string>& topics);

// Commits offsets as `member_id` in `generation`.
[[nodiscard]] Status commit(Client& client, std::string_view group, std::string_view member_id,
                            std::uint64_t generation, const std::vector<OffsetCommit>& offsets);

// The group's committed position for one partition; empty if none.
[[nodiscard]] Result<std::optional<std::uint64_t>> committed(Client& client, std::string_view group,
                                                             std::string_view topic,
                                                             std::uint32_t partition);

}  // namespace rivet::test

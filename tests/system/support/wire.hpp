#pragma once

// Protocol operations the acceptance tests need, over Midat's TestClient
// (tests/integration/support/test_client.hpp), until the SDK replaces it.

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <rivet/error.hpp>

#include "integration/support/test_client.hpp"
#include "protocol/group_messages.hpp"
#include "protocol/topic_messages.hpp"
#include "record/batch_format.hpp"

namespace rivet::test {

// One record as a consumer sees it.
struct ConsumedRecord {
    std::uint64_t offset = 0;
    std::string value;

    friend bool operator==(const ConsumedRecord&, const ConsumedRecord&) = default;
};

class WireSession {
  public:
    // Connects and completes Hello; null (with a test failure) otherwise.
    [[nodiscard]] static std::unique_ptr<WireSession> open(std::uint16_t port);

    [[nodiscard]] Result<protocol::TopicDescription> create_topic(
        const std::string& name, std::uint32_t partitions,
        protocol::TopicConfigOverrides config = {});
    [[nodiscard]] Result<protocol::TopicDescription> describe(const std::string& name);

    // Publishes one batch with one record per value.
    [[nodiscard]] Result<protocol::PublishResponse> publish(
        const std::string& topic, std::uint32_t partition, const std::vector<std::string>& values,
        record::Compression compression = record::Compression::none);

    [[nodiscard]] Result<FetchedBatches> fetch(const std::string& topic, std::uint32_t partition,
                                               std::uint64_t offset, std::uint32_t max_wait_ms = 0);
    // Every record in [from, high watermark), following next offsets.
    [[nodiscard]] Result<std::vector<ConsumedRecord>> read_all(const std::string& topic,
                                                               std::uint32_t partition,
                                                               std::uint64_t from = 0);

    [[nodiscard]] Result<protocol::JoinGroupResponse> join(const std::string& group,
                                                           std::vector<std::string> topics,
                                                           const std::string& member_id = "");
    [[nodiscard]] Status commit(const std::string& group, const std::string& member_id,
                                std::uint64_t generation,
                                std::vector<protocol::CommitEntry> entries);
    [[nodiscard]] Result<std::optional<std::uint64_t>> committed(const std::string& group,
                                                                 const std::string& topic,
                                                                 std::uint32_t partition);

    [[nodiscard]] TestClient& client() noexcept { return *client_; }

  private:
    explicit WireSession(std::unique_ptr<TestClient> client) noexcept
        : client_(std::move(client)) {}

    std::unique_ptr<TestClient> client_;
};

// The records of concatenated batches at or after `from`.
[[nodiscard]] Result<std::vector<ConsumedRecord>> records_in(ByteSpan batches, std::uint64_t from);

}  // namespace rivet::test

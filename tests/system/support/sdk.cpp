#include "system/support/sdk.hpp"

#include <iterator>

#include "base/try.hpp"

namespace rivet::test {

ClientOptions client_options(std::uint16_t port, std::optional<std::string> token) {
    ClientOptions options;
    options.port = port;
    options.client_name = "rivet-system-tests";
    options.token = std::move(token);
    options.request_timeout = kRequestTimeout;
    return options;
}

Result<Client> connect(std::uint16_t port, std::optional<std::string> token) {
    return Client::connect(client_options(port, std::move(token)));
}

Result<PublishResult> publish(Client& client, std::string_view topic, std::uint32_t partition,
                              const std::vector<std::string>& values) {
    std::vector<Record> records;
    records.reserve(values.size());
    for (const std::string& v : values) {
        records.push_back(Record{.value = v});
    }
    return client.publish(topic, partition, records);
}

Result<std::vector<ConsumedRecord>> read_all(Client& client, std::string_view topic,
                                             std::uint32_t partition, std::uint64_t from) {
    std::vector<ConsumedRecord> out;
    for (std::uint64_t at = from;;) {
        RIVET_ASSIGN_OR_RETURN(FetchResult fetched, client.fetch(topic, partition, at));
        if (fetched.messages.empty()) {
            if (at < fetched.high_watermark) {
                return make_error(ErrorCode::internal,
                                  "fetch at {} below the high watermark {} "
                                  "returned nothing",
                                  at, fetched.high_watermark);
            }
            return out;
        }
        for (Message& m : fetched.messages) {
            out.push_back({m.offset, std::move(m.value)});
        }
        at = fetched.next_offset;
        if (at >= fetched.high_watermark) {
            return out;
        }
    }
}

Result<GroupMembership> join(Client& client, std::string_view group,
                             const std::vector<std::string>& topics) {
    return client.join_group(group, "", topics, kSessionTimeout);
}

Status commit(Client& client, std::string_view group, std::string_view member_id,
              std::uint64_t generation, const std::vector<OffsetCommit>& offsets) {
    return client.commit_offsets(group, member_id, generation, offsets);
}

Result<std::optional<std::uint64_t>> committed(Client& client, std::string_view group,
                                               std::string_view topic, std::uint32_t partition) {
    const std::vector<TopicPartition> wanted{{.topic = std::string(topic), .partition = partition}};
    RIVET_ASSIGN_OR_RETURN(const std::vector<CommittedOffset> entries,
                           client.fetch_committed_offsets(group, wanted));
    if (entries.size() != 1) {
        return make_error(ErrorCode::internal, "expected one committed entry, got {}",
                          entries.size());
    }
    return entries.front().offset;
}

}  // namespace rivet::test

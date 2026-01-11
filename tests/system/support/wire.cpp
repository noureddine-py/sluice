#include "system/support/wire.hpp"

#include <algorithm>

#include <gtest/gtest.h>

#include "base/clock.hpp"
#include "base/try.hpp"
#include "protocol/partition_messages.hpp"
#include "record/batch_builder.hpp"

namespace rivet::test {

std::unique_ptr<WireSession> WireSession::open(std::uint16_t port) {
    auto client = TestClient::connect(port);
    if (!client.ok()) {
        ADD_FAILURE() << "connect to port " << port << ": " << client.error().to_string();
        return nullptr;
    }
    const auto hello = (*client)->hello();
    if (!hello.ok()) {
        ADD_FAILURE() << "hello: " << hello.error().to_string();
        return nullptr;
    }
    return std::unique_ptr<WireSession>(new WireSession(std::move(client).value()));
}

Result<protocol::TopicDescription> WireSession::create_topic(
    const std::string& name, std::uint32_t partitions, protocol::TopicConfigOverrides config) {
    return client_->call(
        protocol::CreateTopicRequest{.name = name, .partitions = partitions, .config = config});
}

Result<protocol::TopicDescription> WireSession::describe(const std::string& name) {
    return client_->call(protocol::DescribeTopicRequest{.name = name});
}

Result<protocol::PublishResponse> WireSession::publish(const std::string& topic,
                                                       std::uint32_t partition,
                                                       const std::vector<std::string>& values,
                                                       record::Compression compression) {
    record::BatchBuilder builder(record::BatchLimits{}, compression);
    for (const std::string& v : values) {
        RIVET_TRY(
            builder.add({.value = as_bytes(v), .timestamp_ms = system_clock().wall_time_ms()}));
    }
    const Bytes batch = builder.finish();
    return client_->call(
        protocol::PublishRequest{.topic = topic, .partition = partition, .batch = batch});
}

Result<FetchedBatches> WireSession::fetch(const std::string& topic, std::uint32_t partition,
                                          std::uint64_t offset, std::uint32_t max_wait_ms) {
    return client_->fetch(protocol::FetchRequest{.topic = topic,
                                                 .partition = partition,
                                                 .offset = offset,
                                                 .max_bytes = 1U << 20U,
                                                 .max_wait_ms = max_wait_ms},
                          kWireTimeout + std::chrono::milliseconds(max_wait_ms));
}

Result<std::vector<ConsumedRecord>> WireSession::read_all(const std::string& topic,
                                                          std::uint32_t partition,
                                                          std::uint64_t from) {
    std::vector<ConsumedRecord> out;
    for (std::uint64_t at = from;;) {
        RIVET_ASSIGN_OR_RETURN(const FetchedBatches fetched, fetch(topic, partition, at));
        if (fetched.batches.empty()) {
            return out;
        }
        RIVET_ASSIGN_OR_RETURN(std::vector<ConsumedRecord> records,
                               records_in(fetched.batches, at));
        if (records.empty()) {
            return make_error(ErrorCode::internal, "fetch at {} returned no record at or after it",
                              at);
        }
        at = records.back().offset + 1;
        out.insert(out.end(), std::make_move_iterator(records.begin()),
                   std::make_move_iterator(records.end()));
        if (at >= fetched.high_watermark) {
            return out;
        }
    }
}

Result<protocol::JoinGroupResponse> WireSession::join(const std::string& group,
                                                      std::vector<std::string> topics,
                                                      const std::string& member_id) {
    std::sort(topics.begin(), topics.end());
    return client_->call(protocol::JoinGroupRequest{.group = group,
                                                    .member_id = member_id,
                                                    .session_timeout_ms = 30'000,
                                                    .topics = std::move(topics)});
}

Status WireSession::commit(const std::string& group, const std::string& member_id,
                           std::uint64_t generation, std::vector<protocol::CommitEntry> entries) {
    std::sort(entries.begin(), entries.end(), [](const auto& a, const auto& b) {
        return std::tie(a.topic, a.partition) < std::tie(b.topic, b.partition);
    });
    RIVET_ASSIGN_OR_RETURN(const auto ignored, client_->call(protocol::CommitOffsetsRequest{
                                                   .group = group,
                                                   .member_id = member_id,
                                                   .generation = generation,
                                                   .entries = std::move(entries)}));
    (void)ignored;
    return {};
}

Result<std::optional<std::uint64_t>> WireSession::committed(const std::string& group,
                                                            const std::string& topic,
                                                            std::uint32_t partition) {
    RIVET_ASSIGN_OR_RETURN(const auto response,
                           client_->call(protocol::FetchCommittedOffsetsRequest{
                               .group = group, .partitions = {{topic, partition}}}));
    if (response.entries.size() != 1) {
        return make_error(ErrorCode::internal, "expected one committed entry, got {}",
                          response.entries.size());
    }
    return response.entries.front().offset;
}

Result<std::vector<ConsumedRecord>> records_in(ByteSpan batches, std::uint64_t from) {
    std::vector<ConsumedRecord> out;
    std::size_t pos = 0;
    while (pos < batches.size()) {
        const ByteSpan rest = batches.subspan(pos);
        RIVET_ASSIGN_OR_RETURN(
            const record::BatchHeader header,
            record::decode_batch_header(rest, record::BatchLimits::kMaxBatchBytesCap,
                                        ErrorCode::corrupt_data));
        const ByteSpan batch = rest.first(header.batch_length);
        record::RecordIterator records(batch, header);
        for (;;) {
            RIVET_ASSIGN_OR_RETURN(const auto rec, records.next());
            if (!rec) {
                break;
            }
            if (rec->offset >= from) {
                out.push_back({rec->offset, to_string(rec->value)});
            }
        }
        pos += header.batch_length;
    }
    return out;
}

}  // namespace rivet::test

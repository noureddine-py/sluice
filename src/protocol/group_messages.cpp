#include "protocol/group_messages.hpp"

#include <string_view>
#include <tuple>

#include "base/try.hpp"

namespace rivet::protocol {
namespace {

// Encoded sizes of the smallest list elements, for body::read_count.
constexpr std::size_t kMinAssignmentSize = body::kMinStringSize + 4;
constexpr std::size_t kMinPartitionSize = 4;
constexpr std::size_t kMinCommitEntrySize = body::kMinStringSize + 4 + 8 + body::kMinStringSize;
constexpr std::size_t kMinTopicPartitionSize = body::kMinStringSize + 4;
constexpr std::size_t kMinCommittedOffsetSize = body::kMinStringSize + 4 + 1 + body::kMinStringSize;

Status check_group(const std::string& group) {
    return body::check_size("group name", group.size(), kMaxNameSize);
}

Status check_topic(const std::string& topic) {
    return body::check_size("topic name", topic.size(), kMaxNameSize);
}

Status check_member(const std::string& member_id) {
    return body::check_size("member_id", member_id.size(), kMaxMemberIdSize);
}

Status check_metadata(const std::string& metadata) {
    return body::check_size("commit metadata", metadata.size(), kMaxCommitMetadataSize);
}

// Sort key of every (topic, partition) set.
template <typename Entry>
auto by_topic_partition(const Entry& e) {
    return std::tie(e.topic, e.partition);
}

const std::string& by_topic(const TopicAssignment& a) {
    return a.topic;
}

std::uint32_t by_value(std::uint32_t v) {
    return v;
}

const std::string& by_string(const std::string& s) {
    return s;
}

Result<std::string> read_name(ByteReader& in) {
    return body::read_string(in, kMaxNameSize);
}

Result<std::uint32_t> read_u32(ByteReader& in) {
    return in.u32();
}

Result<std::uint64_t> read_u64(ByteReader& in) {
    return in.u64();
}

void write_string(ByteWriter& out, const std::string& s) {
    out.string16(s);
}

void write_u32(ByteWriter& out, std::uint32_t v) {
    out.u32(v);
}

void write_assignment(ByteWriter& out, const TopicAssignment& a) {
    out.string16(a.topic);
    body::write_list(out, a.partitions, write_u32);
}

Result<TopicAssignment> read_assignment(ByteReader& in) {
    TopicAssignment a;
    RIVET_ASSIGN_OR_RETURN(a.topic, read_name(in));
    RIVET_ASSIGN_OR_RETURN(
        a.partitions,
        body::read_list<std::uint32_t>(in, kMaxPartitionsPerTopic, kMinPartitionSize, read_u32));
    return a;
}

void write_commit_entry(ByteWriter& out, const CommitEntry& e) {
    out.string16(e.topic);
    out.u32(e.partition);
    out.u64(e.offset);
    out.string16(e.metadata);
}

Result<CommitEntry> read_commit_entry(ByteReader& in) {
    CommitEntry e;
    RIVET_ASSIGN_OR_RETURN(e.topic, read_name(in));
    RIVET_ASSIGN_OR_RETURN(e.partition, in.u32());
    RIVET_ASSIGN_OR_RETURN(e.offset, in.u64());
    RIVET_ASSIGN_OR_RETURN(e.metadata, body::read_string(in, kMaxCommitMetadataSize));
    return e;
}

void write_topic_partition(ByteWriter& out, const TopicPartition& tp) {
    out.string16(tp.topic);
    out.u32(tp.partition);
}

Result<TopicPartition> read_topic_partition(ByteReader& in) {
    TopicPartition tp;
    RIVET_ASSIGN_OR_RETURN(tp.topic, read_name(in));
    RIVET_ASSIGN_OR_RETURN(tp.partition, in.u32());
    return tp;
}

void write_committed_offset(ByteWriter& out, const CommittedOffset& c) {
    out.string16(c.topic);
    out.u32(c.partition);
    body::write_optional(out, c.offset, [](ByteWriter& o, std::uint64_t v) { o.u64(v); });
    out.string16(c.metadata);
}

Result<CommittedOffset> read_committed_offset(ByteReader& in) {
    CommittedOffset c;
    RIVET_ASSIGN_OR_RETURN(c.topic, read_name(in));
    RIVET_ASSIGN_OR_RETURN(c.partition, in.u32());
    RIVET_ASSIGN_OR_RETURN(c.offset, body::read_optional<std::uint64_t>(in, read_u64));
    RIVET_ASSIGN_OR_RETURN(c.metadata, body::read_string(in, kMaxCommitMetadataSize));
    return c;
}

constexpr std::size_t kMinMemberSize = body::kMinStringSize + 4 + 4 + 4;
constexpr std::size_t kMinPositionSize =
    body::kMinStringSize + 4 + 1 + body::kMinStringSize + 8 + 1;

void write_member(ByteWriter& out, const GroupMember& m) {
    out.string16(m.member_id);
    out.u32(m.lease_remaining_ms);
    body::write_list(out, m.topics, write_string);
    body::write_list(out, m.assignment, write_assignment);
}

Result<GroupMember> read_member(ByteReader& in) {
    GroupMember m;
    RIVET_ASSIGN_OR_RETURN(m.member_id, body::read_string(in, kMaxMemberIdSize));
    RIVET_ASSIGN_OR_RETURN(m.lease_remaining_ms, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.topics, body::read_list<std::string>(in, kMaxSubscribedTopics,
                                                                  body::kMinStringSize, read_name));
    RIVET_ASSIGN_OR_RETURN(
        m.assignment, body::read_list<TopicAssignment>(in, kMaxSubscribedTopics, kMinAssignmentSize,
                                                       read_assignment));
    return m;
}

void write_position(ByteWriter& out, const GroupPosition& p) {
    out.string16(p.topic);
    out.u32(p.partition);
    body::write_optional(out, p.committed, [](ByteWriter& o, std::uint64_t v) { o.u64(v); });
    out.string16(p.metadata);
    out.u64(p.high_watermark);
    body::write_optional(out, p.lag, [](ByteWriter& o, std::uint64_t v) { o.u64(v); });
}

Result<GroupPosition> read_position(ByteReader& in) {
    GroupPosition p;
    RIVET_ASSIGN_OR_RETURN(p.topic, read_name(in));
    RIVET_ASSIGN_OR_RETURN(p.partition, in.u32());
    RIVET_ASSIGN_OR_RETURN(p.committed, body::read_optional<std::uint64_t>(in, read_u64));
    RIVET_ASSIGN_OR_RETURN(p.metadata, body::read_string(in, kMaxCommitMetadataSize));
    RIVET_ASSIGN_OR_RETURN(p.high_watermark, in.u64());
    RIVET_ASSIGN_OR_RETURN(p.lag, body::read_optional<std::uint64_t>(in, read_u64));
    return p;
}

Result<DescribeGroupResponse> read_describe_response(ByteReader& in) {
    DescribeGroupResponse m;
    RIVET_ASSIGN_OR_RETURN(m.generation, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.members, body::read_list<GroupMember>(in, kMaxDescribedMembers,
                                                                   kMinMemberSize, read_member));
    RIVET_ASSIGN_OR_RETURN(
        m.positions,
        body::read_list<GroupPosition>(in, kMaxCommitEntries, kMinPositionSize, read_position));
    return m;
}

Result<DescribeGroupRequest> read_describe(ByteReader& in) {
    DescribeGroupRequest m;
    RIVET_ASSIGN_OR_RETURN(m.group, read_name(in));
    return m;
}

Result<JoinGroupRequest> read_join(ByteReader& in) {
    JoinGroupRequest m;
    RIVET_ASSIGN_OR_RETURN(m.group, read_name(in));
    RIVET_ASSIGN_OR_RETURN(m.member_id, body::read_string(in, kMaxMemberIdSize));
    RIVET_ASSIGN_OR_RETURN(m.session_timeout_ms, in.u32());
    RIVET_ASSIGN_OR_RETURN(m.topics, body::read_list<std::string>(in, kMaxSubscribedTopics,
                                                                  body::kMinStringSize, read_name));
    return m;
}

Result<JoinGroupResponse> read_join_response(ByteReader& in) {
    JoinGroupResponse m;
    RIVET_ASSIGN_OR_RETURN(m.member_id, body::read_string(in, kMaxMemberIdSize));
    RIVET_ASSIGN_OR_RETURN(m.generation, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.session_timeout_ms, in.u32());
    RIVET_ASSIGN_OR_RETURN(
        m.assignment, body::read_list<TopicAssignment>(in, kMaxSubscribedTopics, kMinAssignmentSize,
                                                       read_assignment));
    return m;
}

Result<HeartbeatRequest> read_heartbeat(ByteReader& in) {
    HeartbeatRequest m;
    RIVET_ASSIGN_OR_RETURN(m.group, read_name(in));
    RIVET_ASSIGN_OR_RETURN(m.member_id, body::read_string(in, kMaxMemberIdSize));
    RIVET_ASSIGN_OR_RETURN(m.generation, in.u64());
    return m;
}

Result<CommitOffsetsRequest> read_commit(ByteReader& in) {
    CommitOffsetsRequest m;
    RIVET_ASSIGN_OR_RETURN(m.group, read_name(in));
    RIVET_ASSIGN_OR_RETURN(m.member_id, body::read_string(in, kMaxMemberIdSize));
    RIVET_ASSIGN_OR_RETURN(m.generation, in.u64());
    RIVET_ASSIGN_OR_RETURN(m.entries,
                           body::read_list<CommitEntry>(in, kMaxCommitEntries, kMinCommitEntrySize,
                                                        read_commit_entry));
    return m;
}

Result<FetchCommittedOffsetsRequest> read_fetch_committed(ByteReader& in) {
    FetchCommittedOffsetsRequest m;
    RIVET_ASSIGN_OR_RETURN(m.group, read_name(in));
    RIVET_ASSIGN_OR_RETURN(
        m.partitions, body::read_list<TopicPartition>(in, kMaxCommitEntries, kMinTopicPartitionSize,
                                                      read_topic_partition));
    return m;
}

Result<FetchCommittedOffsetsResponse> read_fetch_committed_response(ByteReader& in) {
    FetchCommittedOffsetsResponse m;
    RIVET_ASSIGN_OR_RETURN(
        m.entries, body::read_list<CommittedOffset>(in, kMaxCommitEntries, kMinCommittedOffsetSize,
                                                    read_committed_offset));
    return m;
}

Result<LeaveGroupRequest> read_leave(ByteReader& in) {
    LeaveGroupRequest m;
    RIVET_ASSIGN_OR_RETURN(m.group, read_name(in));
    RIVET_ASSIGN_OR_RETURN(m.member_id, body::read_string(in, kMaxMemberIdSize));
    return m;
}

}  // namespace

Status JoinGroupRequest::validate() const {
    RIVET_TRY(check_group(group));
    RIVET_TRY(check_member(member_id));
    RIVET_TRY(body::check_count("subscribed topics", topics.size(), kMaxSubscribedTopics));
    for (const std::string& topic : topics) {
        RIVET_TRY(check_topic(topic));
    }
    return body::check_strictly_ascending("subscribed topics", topics, by_string);
}

void JoinGroupRequest::encode(ByteWriter& out) const {
    out.string16(group);
    out.string16(member_id);
    out.u32(session_timeout_ms);
    body::write_list(out, topics, write_string);
}

Result<JoinGroupRequest> JoinGroupRequest::decode(ByteSpan body) {
    return body::decode_body<JoinGroupRequest>(body, "JoinGroup request", read_join);
}

Status JoinGroupResponse::validate() const {
    if (member_id.empty()) {
        return make_error(ErrorCode::invalid_argument, "member_id is empty");
    }
    RIVET_TRY(check_member(member_id));
    if (generation == 0) {
        return make_error(ErrorCode::invalid_argument, "generation 0 is never issued");
    }
    RIVET_TRY(body::check_count("assignment", assignment.size(), kMaxSubscribedTopics));
    for (const TopicAssignment& a : assignment) {
        RIVET_TRY(check_topic(a.topic));
        RIVET_TRY(
            body::check_count("assigned partitions", a.partitions.size(), kMaxPartitionsPerTopic));
        RIVET_TRY(body::check_strictly_ascending("assigned partitions", a.partitions, by_value));
    }
    return body::check_strictly_ascending("assignment", assignment, by_topic);
}

void JoinGroupResponse::encode(ByteWriter& out) const {
    out.string16(member_id);
    out.u64(generation);
    out.u32(session_timeout_ms);
    body::write_list(out, assignment, write_assignment);
}

Result<JoinGroupResponse> JoinGroupResponse::decode(ByteSpan body) {
    return body::decode_body<JoinGroupResponse>(body, "JoinGroup response", read_join_response);
}

Status HeartbeatRequest::validate() const {
    RIVET_TRY(check_group(group));
    return check_member(member_id);
}

void HeartbeatRequest::encode(ByteWriter& out) const {
    out.string16(group);
    out.string16(member_id);
    out.u64(generation);
}

Result<HeartbeatRequest> HeartbeatRequest::decode(ByteSpan body) {
    return body::decode_body<HeartbeatRequest>(body, "Heartbeat request", read_heartbeat);
}

Status CommitOffsetsRequest::validate() const {
    RIVET_TRY(check_group(group));
    RIVET_TRY(check_member(member_id));
    RIVET_TRY(body::check_count("commit entries", entries.size(), kMaxCommitEntries));
    for (const CommitEntry& e : entries) {
        RIVET_TRY(check_topic(e.topic));
        RIVET_TRY(check_metadata(e.metadata));
    }
    return body::check_strictly_ascending("commit entries", entries,
                                          by_topic_partition<CommitEntry>);
}

void CommitOffsetsRequest::encode(ByteWriter& out) const {
    out.string16(group);
    out.string16(member_id);
    out.u64(generation);
    body::write_list(out, entries, write_commit_entry);
}

Result<CommitOffsetsRequest> CommitOffsetsRequest::decode(ByteSpan body) {
    return body::decode_body<CommitOffsetsRequest>(body, "CommitOffsets request", read_commit);
}

Status FetchCommittedOffsetsRequest::validate() const {
    RIVET_TRY(check_group(group));
    RIVET_TRY(body::check_count("partitions", partitions.size(), kMaxCommitEntries));
    for (const TopicPartition& tp : partitions) {
        RIVET_TRY(check_topic(tp.topic));
    }
    return body::check_strictly_ascending("partitions", partitions,
                                          by_topic_partition<TopicPartition>);
}

void FetchCommittedOffsetsRequest::encode(ByteWriter& out) const {
    out.string16(group);
    body::write_list(out, partitions, write_topic_partition);
}

Result<FetchCommittedOffsetsRequest> FetchCommittedOffsetsRequest::decode(ByteSpan body) {
    return body::decode_body<FetchCommittedOffsetsRequest>(body, "FetchCommittedOffsets request",
                                                           read_fetch_committed);
}

Status FetchCommittedOffsetsResponse::validate() const {
    RIVET_TRY(body::check_count("committed offsets", entries.size(), kMaxCommitEntries));
    for (const CommittedOffset& c : entries) {
        RIVET_TRY(check_topic(c.topic));
        RIVET_TRY(check_metadata(c.metadata));
        if (!c.offset && !c.metadata.empty()) {
            return make_error(ErrorCode::invalid_argument,
                              "{}/{} has commit metadata but no committed offset", c.topic,
                              c.partition);
        }
    }
    return body::check_strictly_ascending("committed offsets", entries,
                                          by_topic_partition<CommittedOffset>);
}

void FetchCommittedOffsetsResponse::encode(ByteWriter& out) const {
    body::write_list(out, entries, write_committed_offset);
}

Result<FetchCommittedOffsetsResponse> FetchCommittedOffsetsResponse::decode(ByteSpan body) {
    return body::decode_body<FetchCommittedOffsetsResponse>(body, "FetchCommittedOffsets response",
                                                            read_fetch_committed_response);
}

Status LeaveGroupRequest::validate() const {
    RIVET_TRY(check_group(group));
    return check_member(member_id);
}

void LeaveGroupRequest::encode(ByteWriter& out) const {
    out.string16(group);
    out.string16(member_id);
}

Result<LeaveGroupRequest> LeaveGroupRequest::decode(ByteSpan body) {
    return body::decode_body<LeaveGroupRequest>(body, "LeaveGroup request", read_leave);
}

Status DescribeGroupResponse::validate() const {
    RIVET_TRY(body::check_count("members", members.size(), kMaxDescribedMembers));
    for (const GroupMember& m : members) {
        if (m.member_id.empty()) {
            return make_error(ErrorCode::invalid_argument, "member_id is empty");
        }
        RIVET_TRY(check_member(m.member_id));
        RIVET_TRY(body::check_count("subscribed topics", m.topics.size(), kMaxSubscribedTopics));
        for (const std::string& topic : m.topics) {
            RIVET_TRY(check_topic(topic));
        }
        RIVET_TRY(body::check_strictly_ascending("subscribed topics", m.topics, by_string));
        RIVET_TRY(body::check_count("assignment", m.assignment.size(), kMaxSubscribedTopics));
        for (const TopicAssignment& a : m.assignment) {
            RIVET_TRY(check_topic(a.topic));
            RIVET_TRY(body::check_count("assigned partitions", a.partitions.size(),
                                        kMaxPartitionsPerTopic));
            RIVET_TRY(
                body::check_strictly_ascending("assigned partitions", a.partitions, by_value));
        }
        RIVET_TRY(body::check_strictly_ascending("assignment", m.assignment, by_topic));
    }
    RIVET_TRY(body::check_strictly_ascending(
        "members", members,
        [](const GroupMember& m) -> const std::string& { return m.member_id; }));
    RIVET_TRY(body::check_count("positions", positions.size(), kMaxCommitEntries));
    for (const GroupPosition& p : positions) {
        RIVET_TRY(check_topic(p.topic));
        RIVET_TRY(check_metadata(p.metadata));
        if (p.committed.has_value() != p.lag.has_value()) {
            return make_error(ErrorCode::invalid_argument,
                              "partition {} of {} has a lag without a committed position or the "
                              "other way round",
                              p.partition, p.topic);
        }
        if (!p.committed && !p.metadata.empty()) {
            return make_error(ErrorCode::invalid_argument,
                              "partition {} of {} has metadata but no committed position",
                              p.partition, p.topic);
        }
    }
    return body::check_strictly_ascending("positions", positions,
                                          by_topic_partition<GroupPosition>);
}

void DescribeGroupResponse::encode(ByteWriter& out) const {
    out.u64(generation);
    body::write_list(out, members, write_member);
    body::write_list(out, positions, write_position);
}

Result<DescribeGroupResponse> DescribeGroupResponse::decode(ByteSpan body) {
    return body::decode_body<DescribeGroupResponse>(body, "DescribeGroup response",
                                                    read_describe_response);
}

Status DescribeGroupRequest::validate() const {
    return check_group(group);
}

void DescribeGroupRequest::encode(ByteWriter& out) const {
    out.string16(group);
}

Result<DescribeGroupRequest> DescribeGroupRequest::decode(ByteSpan body) {
    return body::decode_body<DescribeGroupRequest>(body, "DescribeGroup request", read_describe);
}

}  // namespace rivet::protocol

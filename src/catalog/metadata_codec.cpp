#include "catalog/metadata_codec.hpp"

#include <algorithm>
#include <limits>

#include "base/crc32c.hpp"
#include "base/try.hpp"

namespace rivet::catalog {
namespace {

constexpr ErrorCode kCorrupt = ErrorCode::corrupt_data;

enum class EntryType : std::uint16_t {
    server_started = 1,
    topic_created = 2,
    topic_config_updated = 3,
    topic_deleting = 4,
    topic_deleted = 5,
    offsets_committed = 6,
    topic_partitions_added = 7,
};

void encode_optional_i64(ByteWriter& w, const std::optional<std::int64_t>& v) {
    w.i64(v.value_or(-1));
}

Result<std::optional<std::int64_t>> decode_optional_i64(ByteReader& r) {
    RIVET_ASSIGN_OR_RETURN(const std::int64_t v, r.i64());
    if (v == -1) {
        return std::optional<std::int64_t>();
    }
    if (v < 0) {
        return make_error(kCorrupt, "negative limit {}", v);
    }
    return std::optional<std::int64_t>(v);
}

void encode_config(ByteWriter& w, const TopicConfig& c) {
    w.u8(static_cast<std::uint8_t>(c.durability));
    encode_optional_i64(w, c.retention_ms);
    encode_optional_i64(
        w, c.retention_bytes
               ? std::optional<std::int64_t>(static_cast<std::int64_t>(std::min<std::uint64_t>(
                     *c.retention_bytes, std::numeric_limits<std::int64_t>::max())))
               : std::nullopt);
    w.u64(c.segment_bytes);
    w.i64(c.segment_ms);
    w.u32(c.max_batch_bytes);
}

Result<TopicConfig> decode_config(ByteReader& r) {
    TopicConfig c;
    RIVET_ASSIGN_OR_RETURN(const std::uint8_t durability, r.u8());
    if (durability > static_cast<std::uint8_t>(storage::Durability::os_buffered)) {
        return make_error(kCorrupt, "unknown durability {}", durability);
    }
    c.durability = static_cast<storage::Durability>(durability);
    RIVET_ASSIGN_OR_RETURN(c.retention_ms, decode_optional_i64(r));
    RIVET_ASSIGN_OR_RETURN(const auto retention_bytes, decode_optional_i64(r));
    c.retention_bytes.reset();
    if (retention_bytes) {
        c.retention_bytes = static_cast<std::uint64_t>(*retention_bytes);
    }
    RIVET_ASSIGN_OR_RETURN(c.segment_bytes, r.u64());
    RIVET_ASSIGN_OR_RETURN(c.segment_ms, r.i64());
    RIVET_ASSIGN_OR_RETURN(c.max_batch_bytes, r.u32());
    if (Status valid = c.validate(); !valid.ok()) {
        return with_context(Error(kCorrupt, valid.error().message()), "stored topic config");
    }
    return c;
}

void encode_topic(ByteWriter& w, const TopicInfo& t) {
    w.u64(t.id);
    w.string16(t.name);
    w.u32(t.partitions);
    encode_config(w, t.config);
    w.i64(t.created_ms);
}

Result<TopicInfo> decode_topic(ByteReader& r) {
    TopicInfo t;
    RIVET_ASSIGN_OR_RETURN(t.id, r.u64());
    RIVET_ASSIGN_OR_RETURN(const std::string_view name, r.string16(kMaxNameLength));
    t.name = std::string(name);
    if (Status valid = validate_topic_name(t.name); !valid.ok()) {
        return Error(kCorrupt, valid.error().message());
    }
    RIVET_ASSIGN_OR_RETURN(t.partitions, r.u32());
    if (t.partitions == 0 || t.partitions > kMaxPartitionsPerTopic) {
        return make_error(kCorrupt, "topic {} has invalid partition count {}", t.id, t.partitions);
    }
    RIVET_ASSIGN_OR_RETURN(t.config, decode_config(r));
    RIVET_ASSIGN_OR_RETURN(t.created_ms, r.i64());
    return t;
}

Result<std::string> decode_group(ByteReader& r) {
    RIVET_ASSIGN_OR_RETURN(const std::string_view group, r.string16(kMaxNameLength));
    if (Status valid = validate_group_name(group); !valid.ok()) {
        return Error(kCorrupt, valid.error().message());
    }
    return std::string(group);
}

void encode_position(ByteWriter& w, const CommittedPosition& p) {
    w.u64(p.offset);
    w.u64(p.generation);
    w.string16(p.metadata);
    w.i64(p.commit_time_ms);
}

Result<CommittedPosition> decode_position(ByteReader& r) {
    CommittedPosition p;
    RIVET_ASSIGN_OR_RETURN(p.offset, r.u64());
    RIVET_ASSIGN_OR_RETURN(p.generation, r.u64());
    RIVET_ASSIGN_OR_RETURN(const std::string_view metadata, r.string16(kMaxCommitMetadataBytes));
    p.metadata = std::string(metadata);
    RIVET_ASSIGN_OR_RETURN(p.commit_time_ms, r.i64());
    return p;
}

Error inconsistent(std::string message) {
    return Error(kCorrupt, "metadata entry inconsistent with catalog: " + std::move(message));
}

}  // namespace

const TopicInfo* CatalogState::find_topic(std::string_view name) const {
    for (const auto& [id, topic] : topics) {
        if (topic.name == name) {
            return &topic;
        }
    }
    return nullptr;
}

const TopicInfo* CatalogState::find_topic(std::uint64_t id) const {
    const auto it = topics.find(id);
    return it == topics.end() ? nullptr : &it->second;
}

Bytes encode_entry(const MetadataEntry& entry) {
    Bytes out;
    ByteWriter w(out);
    std::visit(
        [&](const auto& e) {
            using T = std::decay_t<decltype(e)>;
            if constexpr (std::is_same_v<T, ServerStarted>) {
                w.u16(static_cast<std::uint16_t>(EntryType::server_started));
                w.u64(e.incarnation);
            } else if constexpr (std::is_same_v<T, TopicCreated>) {
                w.u16(static_cast<std::uint16_t>(EntryType::topic_created));
                encode_topic(w, e.topic);
            } else if constexpr (std::is_same_v<T, TopicConfigUpdated>) {
                w.u16(static_cast<std::uint16_t>(EntryType::topic_config_updated));
                w.u64(e.topic_id);
                encode_config(w, e.config);
            } else if constexpr (std::is_same_v<T, TopicDeleting>) {
                w.u16(static_cast<std::uint16_t>(EntryType::topic_deleting));
                w.u64(e.topic_id);
            } else if constexpr (std::is_same_v<T, TopicDeleted>) {
                w.u16(static_cast<std::uint16_t>(EntryType::topic_deleted));
                w.u64(e.topic_id);
            } else if constexpr (std::is_same_v<T, TopicPartitionsAdded>) {
                w.u16(static_cast<std::uint16_t>(EntryType::topic_partitions_added));
                w.u64(e.topic_id);
                w.u32(e.partitions);
            } else {
                static_assert(std::is_same_v<T, OffsetsCommitted>);
                w.u16(static_cast<std::uint16_t>(EntryType::offsets_committed));
                w.string16(e.group);
                w.i64(e.commit_time_ms);
                w.u32(static_cast<std::uint32_t>(e.commits.size()));
                for (const OffsetCommit& c : e.commits) {
                    w.u64(c.topic_id);
                    w.u32(c.partition);
                    w.u64(c.offset);
                    w.u64(c.generation);
                    w.string16(c.metadata);
                }
            }
        },
        entry);
    return out;
}

Result<MetadataEntry> decode_entry(ByteSpan data) {
    ByteReader r(data, kCorrupt);
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t type, r.u16());
    MetadataEntry out;
    switch (static_cast<EntryType>(type)) {
        case EntryType::server_started: {
            ServerStarted e;
            RIVET_ASSIGN_OR_RETURN(e.incarnation, r.u64());
            out = e;
            break;
        }
        case EntryType::topic_created: {
            TopicCreated e;
            RIVET_ASSIGN_OR_RETURN(e.topic, decode_topic(r));
            out = std::move(e);
            break;
        }
        case EntryType::topic_config_updated: {
            TopicConfigUpdated e;
            RIVET_ASSIGN_OR_RETURN(e.topic_id, r.u64());
            RIVET_ASSIGN_OR_RETURN(e.config, decode_config(r));
            out = e;
            break;
        }
        case EntryType::topic_deleting: {
            TopicDeleting e;
            RIVET_ASSIGN_OR_RETURN(e.topic_id, r.u64());
            out = e;
            break;
        }
        case EntryType::topic_deleted: {
            TopicDeleted e;
            RIVET_ASSIGN_OR_RETURN(e.topic_id, r.u64());
            out = e;
            break;
        }
        case EntryType::topic_partitions_added: {
            TopicPartitionsAdded e;
            RIVET_ASSIGN_OR_RETURN(e.topic_id, r.u64());
            RIVET_ASSIGN_OR_RETURN(e.partitions, r.u32());
            out = e;
            break;
        }
        case EntryType::offsets_committed: {
            OffsetsCommitted e;
            RIVET_ASSIGN_OR_RETURN(e.group, decode_group(r));
            RIVET_ASSIGN_OR_RETURN(e.commit_time_ms, r.i64());
            RIVET_ASSIGN_OR_RETURN(const std::uint32_t count, r.u32());
            // Each commit occupies at least 30 bytes, which bounds the
            // reservation by the input actually present.
            e.commits.reserve(std::min<std::size_t>(count, r.remaining() / 30));
            for (std::uint32_t i = 0; i < count; ++i) {
                OffsetCommit c;
                RIVET_ASSIGN_OR_RETURN(c.topic_id, r.u64());
                RIVET_ASSIGN_OR_RETURN(c.partition, r.u32());
                RIVET_ASSIGN_OR_RETURN(c.offset, r.u64());
                RIVET_ASSIGN_OR_RETURN(c.generation, r.u64());
                RIVET_ASSIGN_OR_RETURN(const std::string_view meta,
                                       r.string16(kMaxCommitMetadataBytes));
                c.metadata = std::string(meta);
                e.commits.push_back(std::move(c));
            }
            out = std::move(e);
            break;
        }
        default:
            return make_error(ErrorCode::unsupported_format,
                              "metadata entry type {} is not supported by this build", type);
    }
    RIVET_TRY(r.expect_end());
    return out;
}

Status check_entry(const CatalogState& state, const MetadataEntry& entry) {
    return std::visit(
        [&](const auto& e) -> Status {
            using T = std::decay_t<decltype(e)>;
            if constexpr (std::is_same_v<T, ServerStarted>) {
                if (e.incarnation <= state.incarnation) {
                    return inconsistent(std::format("incarnation {} does not follow {}",
                                                    e.incarnation, state.incarnation));
                }
            } else if constexpr (std::is_same_v<T, TopicCreated>) {
                // Ids are assigned from next_topic_id and never reused, so a
                // smaller id cannot be ours; the largest u64 would make
                // next_topic_id wrap to zero.
                if (e.topic.id < state.next_topic_id
                    || e.topic.id == std::numeric_limits<std::uint64_t>::max()) {
                    return inconsistent(std::format("topic id {} is not a fresh id (next is {})",
                                                    e.topic.id, state.next_topic_id));
                }
                if (state.topics.contains(e.topic.id)) {
                    return inconsistent(std::format("topic id {} already exists", e.topic.id));
                }
                if (state.find_topic(e.topic.name) != nullptr) {
                    return inconsistent("topic name " + e.topic.name + " already exists");
                }
            } else if constexpr (std::is_same_v<T, TopicConfigUpdated>
                                 || std::is_same_v<T, TopicDeleting>) {
                const TopicInfo* t = state.find_topic(e.topic_id);
                if (t == nullptr || t->state != TopicState::active) {
                    return inconsistent(std::format("entry names unknown topic {}", e.topic_id));
                }
            } else if constexpr (std::is_same_v<T, TopicDeleted>) {
                const TopicInfo* t = state.find_topic(e.topic_id);
                if (t == nullptr || t->state != TopicState::deleting) {
                    return inconsistent(
                        std::format("topic {} deleted without being marked deleting", e.topic_id));
                }
            } else if constexpr (std::is_same_v<T, TopicPartitionsAdded>) {
                const TopicInfo* t = state.find_topic(e.topic_id);
                if (t == nullptr || t->state != TopicState::active) {
                    return inconsistent(std::format("entry names unknown topic {}", e.topic_id));
                }
                if (e.partitions <= t->partitions || e.partitions > kMaxPartitionsPerTopic) {
                    return inconsistent(std::format("topic {} cannot go from {} to {} partitions",
                                                    e.topic_id, t->partitions, e.partitions));
                }
            } else {
                static_assert(std::is_same_v<T, OffsetsCommitted>);
                for (const OffsetCommit& c : e.commits) {
                    const TopicInfo* t = state.find_topic(c.topic_id);
                    if (t == nullptr || t->state != TopicState::active
                        || c.partition >= t->partitions) {
                        return inconsistent(std::format("commit for unknown partition {}/{}",
                                                        c.topic_id, c.partition));
                    }
                }
            }
            return {};
        },
        entry);
}

void apply_checked_entry(CatalogState& state, const MetadataEntry& entry) {
    std::visit(
        [&](const auto& e) {
            using T = std::decay_t<decltype(e)>;
            if constexpr (std::is_same_v<T, ServerStarted>) {
                state.incarnation = e.incarnation;
            } else if constexpr (std::is_same_v<T, TopicCreated>) {
                TopicInfo topic = e.topic;
                topic.state = TopicState::active;
                state.next_topic_id = std::max(state.next_topic_id, topic.id + 1);
                state.topics.emplace(topic.id, std::move(topic));
            } else if constexpr (std::is_same_v<T, TopicConfigUpdated>) {
                state.topics.at(e.topic_id).config = e.config;
            } else if constexpr (std::is_same_v<T, TopicDeleting>) {
                state.topics.at(e.topic_id).state = TopicState::deleting;
            } else if constexpr (std::is_same_v<T, TopicDeleted>) {
                state.topics.erase(e.topic_id);
                std::erase_if(state.positions,
                              [&](const auto& kv) { return kv.first.topic_id == e.topic_id; });
            } else if constexpr (std::is_same_v<T, TopicPartitionsAdded>) {
                state.topics.at(e.topic_id).partitions = e.partitions;
            } else {
                for (const OffsetCommit& c : e.commits) {
                    state.positions[PositionKey{e.group, c.topic_id, c.partition}] =
                        CommittedPosition{.offset = c.offset,
                                          .generation = c.generation,
                                          .metadata = c.metadata,
                                          .commit_time_ms = e.commit_time_ms};
                }
            }
        },
        entry);
}

Status apply_entry(CatalogState& state, const MetadataEntry& entry) {
    RIVET_TRY(check_entry(state, entry));
    apply_checked_entry(state, entry);
    return {};
}

Bytes encode_snapshot(const Snapshot& snapshot) {
    Bytes payload;
    ByteWriter p(payload);
    const CatalogState& s = snapshot.state;
    p.u64(s.next_topic_id);
    p.u64(s.incarnation);
    p.u32(static_cast<std::uint32_t>(s.topics.size()));
    for (const auto& [id, topic] : s.topics) {
        encode_topic(p, topic);
        p.u8(static_cast<std::uint8_t>(topic.state));
    }
    p.u32(static_cast<std::uint32_t>(s.positions.size()));
    for (const auto& [key, position] : s.positions) {
        p.string16(key.group);
        p.u64(key.topic_id);
        p.u32(key.partition);
        encode_position(p, position);
    }

    Bytes out;
    ByteWriter w(out);
    w.u32(kSnapshotMagic);
    w.u16(kSnapshotVersion);
    w.u16(0);
    w.u64(snapshot.applied_offset);
    w.u32(static_cast<std::uint32_t>(payload.size()));
    w.u32(crc32c(payload));
    w.bytes(payload);
    return out;
}

Result<Snapshot> decode_snapshot(ByteSpan data) {
    ByteReader r(data, kCorrupt);
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t magic, r.u32());
    if (magic != kSnapshotMagic) {
        return make_error(kCorrupt, "bad snapshot magic {:#010x}", magic);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t version, r.u16());
    if (version != kSnapshotVersion) {
        return make_error(ErrorCode::unsupported_format, "unsupported snapshot version {}",
                          version);
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint16_t flags, r.u16());
    if (flags != 0) {
        return make_error(kCorrupt, "snapshot flags {:#x} not zero", flags);
    }
    Snapshot snap;
    RIVET_ASSIGN_OR_RETURN(snap.applied_offset, r.u64());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t payload_length, r.u32());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t stored_crc, r.u32());
    RIVET_ASSIGN_OR_RETURN(const ByteSpan payload, r.bytes(payload_length));
    RIVET_TRY(r.expect_end());
    if (crc32c(payload) != stored_crc) {
        return make_error(kCorrupt, "snapshot payload checksum mismatch");
    }

    ByteReader p(payload, kCorrupt);
    CatalogState& s = snap.state;
    RIVET_ASSIGN_OR_RETURN(s.next_topic_id, p.u64());
    RIVET_ASSIGN_OR_RETURN(s.incarnation, p.u64());
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t topic_count, p.u32());
    for (std::uint32_t i = 0; i < topic_count; ++i) {
        RIVET_ASSIGN_OR_RETURN(TopicInfo topic, decode_topic(p));
        RIVET_ASSIGN_OR_RETURN(const std::uint8_t state, p.u8());
        if (state > static_cast<std::uint8_t>(TopicState::deleting)) {
            return make_error(kCorrupt, "topic {} has unknown state {}", topic.id, state);
        }
        topic.state = static_cast<TopicState>(state);
        if (topic.id >= s.next_topic_id || s.topics.contains(topic.id)
            || s.find_topic(topic.name) != nullptr) {
            return make_error(kCorrupt, "snapshot topic {} ('{}') is duplicated or out of range",
                              topic.id, topic.name);
        }
        const std::uint64_t id = topic.id;
        s.topics.emplace(id, std::move(topic));
    }
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t position_count, p.u32());
    for (std::uint32_t i = 0; i < position_count; ++i) {
        PositionKey key;
        RIVET_ASSIGN_OR_RETURN(key.group, decode_group(p));
        RIVET_ASSIGN_OR_RETURN(key.topic_id, p.u64());
        RIVET_ASSIGN_OR_RETURN(key.partition, p.u32());
        RIVET_ASSIGN_OR_RETURN(CommittedPosition position, decode_position(p));
        const TopicInfo* topic = s.find_topic(key.topic_id);
        if (topic == nullptr || key.partition >= topic->partitions) {
            return make_error(kCorrupt, "snapshot position for unknown partition {}/{}",
                              key.topic_id, key.partition);
        }
        s.positions.emplace(std::move(key), std::move(position));
    }
    RIVET_TRY(p.expect_end());
    return snap;
}

}  // namespace rivet::catalog

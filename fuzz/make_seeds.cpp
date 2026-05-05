// Writes the seed corpus of every fuzz target: a handful of small, valid and
// deliberately broken inputs per target, produced by the real encoders so the
// seeds follow the formats as they change.
//
//   rivet_fuzz_seeds <output-dir>     creates <output-dir>/<target>/<name>
//
// The build runs it before the corpus-replay tests (fixture fuzz_seeds).

#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

#include "catalog/metadata_codec.hpp"
#include "protocol/frame.hpp"
#include "record/batch_builder.hpp"
#include "storage/offset_index.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/repair_apply.hpp"
#include "storage/segment_format.hpp"

namespace {

using namespace rivet;
namespace fs = std::filesystem;

class SeedWriter {
  public:
    explicit SeedWriter(fs::path root) : root_(std::move(root)) {}

    void write(const std::string& target, const std::string& name, ByteSpan bytes) {
        const fs::path dir = root_ / target;
        fs::create_directories(dir);
        std::ofstream out(dir / name, std::ios::binary | std::ios::trunc);
        out.write(as_string_view(bytes).data(), static_cast<std::streamsize>(bytes.size()));
        if (!out) {
            fail("cannot write " + (dir / name).string());
        }
        ++count_;
    }

    void fail(const std::string& why) {
        std::cerr << why << '\n';
        failed_ = true;
    }
    [[nodiscard]] bool failed() const noexcept { return failed_; }
    [[nodiscard]] std::size_t count() const noexcept { return count_; }

  private:
    fs::path root_;
    bool failed_ = false;
    std::size_t count_ = 0;
};

Bytes concat(std::initializer_list<ByteSpan> parts) {
    Bytes out;
    for (const ByteSpan part : parts) {
        out.insert(out.end(), part.begin(), part.end());
    }
    return out;
}

Bytes frame(protocol::MessageType type, bool response, std::uint64_t correlation,
            std::string_view payload) {
    return protocol::encode_frame(type, protocol::FrameFlags{.response = response}, correlation,
                                  as_bytes(payload))
        .value();
}

void frame_decoder_seeds(SeedWriter& out) {
    using protocol::MessageType;
    // Byte 0 seeds chunking, byte 1 selects the limit: 3 = 1024 B, 4 = 64 KiB.
    const auto with = [](std::uint8_t chunking, std::uint8_t limit, ByteSpan stream) {
        return concat({std::vector<std::byte>{std::byte{chunking}, std::byte{limit}}, stream});
    };
    out.write("frame_decoder", "hello", with(7, 4, frame(MessageType::hello, false, 1, "hi")));
    out.write("frame_decoder", "three-frames",
              with(3, 3,
                   concat({frame(MessageType::publish, false, 2, std::string(100, 'x')),
                           frame(MessageType::fetch, true, 3, ""),
                           frame(MessageType::heartbeat, false, 4, "abc")})));
    out.write("frame_decoder", "unknown-type",
              with(11, 4, frame(static_cast<MessageType>(999), false, 5, "?")));
    const Bytes twenty = frame(MessageType::publish, false, 6, std::string(20, 'p'));
    out.write("frame_decoder", "truncated", with(1, 4, ByteSpan(twenty).first(30)));

    Bytes oversized;
    ByteWriter w(oversized);
    (void)protocol::encode_frame_header({.type = MessageType::publish, .payload_size = 4096}, w);
    oversized.resize(oversized.size() + 10);
    out.write("frame_decoder", "over-limit", with(9, 3, oversized));

    Bytes bad_magic = frame(MessageType::hello, false, 7, "x");
    bad_magic[0] ^= std::byte{0xFF};
    out.write("frame_decoder", "bad-magic", with(5, 4, bad_magic));
    Bytes reserved_flag = frame(MessageType::hello, false, 8, "x");
    reserved_flag[8] = std::byte{0x02};  // first byte of the flags field
    out.write("frame_decoder", "reserved-flag", with(2, 4, reserved_flag));
}

void record_batch_seeds(SeedWriter& out) {
    const record::BatchLimits limits{};
    const auto add = [&out](record::BatchBuilder& b, const record::RecordInput& r) {
        if (Status added = b.add(r); !added.ok()) {
            out.fail("seed record rejected: " + added.error().to_string());
        }
    };
    {
        record::BatchBuilder b(limits);
        add(b, {.value = as_bytes("hello"), .timestamp_ms = 1'000});
        out.write("record_batch", "single", b.finish());
        add(b, {.value = as_bytes("hello"), .timestamp_ms = 1'000});
        out.write("record_batch", "rebased", b.finish(12'345));
        add(b, {.value = {}, .timestamp_ms = 5});
        out.write("record_batch", "empty-value", b.finish());
    }
    {
        record::BatchBuilder b(limits);
        const std::vector<record::HeaderInput> headers{{.name = "h1", .value = as_bytes("v1")},
                                                       {.name = "h2", .value = {}}};
        add(b, {.key = as_bytes("k"),
                .value = as_bytes("payload"),
                .headers = headers,
                .timestamp_ms = 2'000});
        add(b, {.value = as_bytes("second"), .timestamp_ms = 1'500});
        out.write("record_batch", "key-and-headers", b.finish());
    }
    {
        record::BatchBuilder b(limits);
        for (int i = 0; i < 50; ++i) {
            const std::string value = "record-" + std::to_string(i);
            add(b, {.value = as_bytes(value), .timestamp_ms = 10'000 + (i * 7 % 13)});
        }
        out.write("record_batch", "fifty-records", b.finish());
    }
    {
        record::BatchBuilder b(limits);
        add(b, {.value = as_bytes("deduplicated"), .timestamp_ms = 3'000});
        out.write("record_batch", "producer",
                  b.finish(0, record::ProducerInfo{
                                  .producer_id = 42, .producer_epoch = 3, .base_sequence = 100}));
    }
}

catalog::CatalogState sample_state() {
    using namespace catalog;
    CatalogState s;
    s.next_topic_id = 3;
    s.incarnation = 5;
    TopicConfig config;
    config.retention_bytes = 1U << 30U;
    s.topics.emplace(1, TopicInfo{.id = 1,
                                  .name = "orders",
                                  .partitions = 4,
                                  .config = config,
                                  .created_ms = 1'700'000'000'000});
    s.topics.emplace(2, TopicInfo{.id = 2,
                                  .name = "old",
                                  .partitions = 1,
                                  .config = TopicConfig{},
                                  .state = TopicState::deleting});
    s.positions.emplace(PositionKey{"billing", 1, 2},
                        CommittedPosition{.offset = 17,
                                          .generation = (5ULL << 32U) | 2,
                                          .metadata = "cursor",
                                          .commit_time_ms = 1'700'000'001});
    return s;
}

void metadata_seeds(SeedWriter& out) {
    using namespace catalog;
    const TopicInfo topic = sample_state().topics.at(1);
    TopicConfig updated = topic.config;
    updated.retention_ms = std::nullopt;
    const std::vector<std::pair<std::string, MetadataEntry>> entries{
        {"server-started", ServerStarted{.incarnation = 6}},
        {"topic-created", TopicCreated{.topic = topic}},
        {"config-updated", TopicConfigUpdated{.topic_id = 1, .config = updated}},
        {"topic-deleting", TopicDeleting{.topic_id = 1}},
        {"topic-deleted", TopicDeleted{.topic_id = 2}},
        {"partitions-added", TopicPartitionsAdded{.topic_id = 1, .partitions = 8}},
        {"offsets-committed", OffsetsCommitted{.group = "billing",
                                               .commit_time_ms = 1'700'000'002,
                                               .commits = {{1, 0, 10, 7, "a"}, {1, 3, 99, 7, ""}}}},
    };
    for (const auto& [name, entry] : entries) {
        out.write("metadata_entry", name, encode_entry(entry));
    }
    out.write("snapshot", "empty", encode_snapshot(Snapshot{}));
    out.write("snapshot", "populated",
              encode_snapshot(Snapshot{.state = sample_state(), .applied_offset = 1'234}));
}

void offset_index_seeds(SeedWriter& out) {
    // Prefix: u64 base offset, u32 segment size, interval selector (1 = 256 B).
    const auto with = [](std::uint64_t base, std::uint32_t segment_size, std::uint8_t selector,
                         ByteSpan index) {
        Bytes prefix;
        ByteWriter w(prefix);
        w.u64(base);
        w.u32(segment_size);
        w.u8(selector);
        return concat({prefix, index});
    };
    storage::OffsetIndex three(100, 256);
    three.on_batch(100, 32, 300, 1'000);
    three.on_batch(110, 332, 300, 1'100);
    three.on_batch(120, 632, 400, 1'050);
    out.write("offset_index", "three-entries", with(100, 1'032, 1, three.encode(1'032)));
    const storage::OffsetIndex empty(0, storage::kDefaultIndexIntervalBytes);
    out.write("offset_index", "empty", with(0, 32, 2, empty.encode(32)));
}

void inspect_fields_seeds(SeedWriter& out) {
    // Prefix: one selector byte, 0 segment header, 1 index, 2 checkpoint,
    // 3 repair intent, 4 snapshot; each kind whole and cut short.
    const auto with = [](std::uint8_t selector, ByteSpan file) {
        const Bytes prefix{static_cast<std::byte>(selector)};
        return concat({prefix, file});
    };
    const auto cut = [](const Bytes& b, std::size_t n) { return ByteSpan(b).first(n); };
    const Bytes header = storage::encode_segment_header({.base_offset = 52'311,
                                                         .created_ms = 1'700'000'000'000,
                                                         .flags = storage::kSegmentFlagFollowsGap});
    out.write("inspect_fields", "segment-header", with(0, header));
    out.write("inspect_fields", "segment-header-cut", with(0, cut(header, 13)));

    storage::OffsetIndex index(100, 1);
    index.on_batch(100, 32, 300, 1'000);
    index.on_batch(110, 332, 300, 1'100);
    const Bytes index_file = index.encode(632);
    out.write("inspect_fields", "index", with(1, index_file));
    out.write("inspect_fields", "index-cut", with(1, cut(index_file, index_file.size() - 5)));

    const Bytes checkpoint = storage::encode_recovery_checkpoint(storage::RecoveryCheckpoint{
        .base_offset = 100,
        .durable_size = 632,
        .next_offset = 120,
        .index = {{.relative_offset = 0, .position = 32, .max_timestamp_ms = 1'000}},
        .producers = {{.producer = {.producer_id = 9, .producer_epoch = 1, .base_sequence = 0},
                       .base_offset = 110,
                       .record_count = 10}}});
    out.write("inspect_fields", "checkpoint", with(2, checkpoint));
    out.write("inspect_fields", "checkpoint-cut", with(2, cut(checkpoint, 40)));

    const Bytes intent = storage::encode_repair_intent(
        storage::RepairIntent{.quarantine = "/q/1/0",
                              .steps = {{.action = storage::RepairAction::quarantine,
                                         .source = 100,
                                         .target = 100,
                                         .bytes = {.begin = 332, .end = 632},
                                         .crc = 7},
                                        {.action = storage::RepairAction::truncate,
                                         .source = 100,
                                         .target = 100,
                                         .bytes = {.begin = 0, .end = 332}}}});
    out.write("inspect_fields", "repair-intent", with(3, intent));
    out.write("inspect_fields", "repair-intent-cut", with(3, cut(intent, intent.size() - 30)));

    using namespace catalog;
    const Bytes snapshot = encode_snapshot(Snapshot{.state = sample_state(), .applied_offset = 9});
    out.write("inspect_fields", "snapshot", with(4, snapshot));
    out.write("inspect_fields", "snapshot-cut", with(4, cut(snapshot, 30)));
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <output-dir>\n";
        return 2;
    }
    SeedWriter out(argv[1]);
    frame_decoder_seeds(out);
    record_batch_seeds(out);
    metadata_seeds(out);
    offset_index_seeds(out);
    inspect_fields_seeds(out);
    std::cerr << "wrote " << out.count() << " seeds to " << argv[1] << '\n';
    return out.failed() ? 1 : 0;
}

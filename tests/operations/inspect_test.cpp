// rivet-admin inspect against data directories written by the real Broker,
// intact and damaged with test::flip_byte or truncation: every kind of file
// is shown, damage is located to the byte with the reason decoding
// stopped, nothing is ever modified, and the JSON has the documented shape.

#include "operations/inspect.hpp"

#include <algorithm>
#include <format>
#include <fstream>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "catalog/metadata_codec.hpp"
#include "cli/support/json_reader.hpp"
#include "operations/catalog_reader.hpp"
#include "operations/fixture.hpp"
#include "record/batch_builder.hpp"
#include "storage/offset_index.hpp"
#include "storage/recovery_checkpoint.hpp"
#include "storage/repair.hpp"
#include "storage/repair_apply.hpp"
#include "storage/segment.hpp"
#include "support/fault_injection_file_system.hpp"
#include "support/file_damage.hpp"
#include "support/temp_dir.hpp"

namespace rivet::operations {
namespace {

namespace fs = std::filesystem;
using test::JsonValue;
using ::testing::HasSubstr;
using ::testing::IsEmpty;
using ::testing::Not;

class InspectTest : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir tmp_{"rivet-ops"};
    fs::path root_ = tmp_ / "data";

    void SetUp() override { test::copy_template(root_); }

    InspectReport inspect(const fs::path& path, InspectOptions options = {}) {
        auto report = inspect_path(fs_, path, options);
        EXPECT_TRUE(report.ok()) << report.error().to_string();
        return report.ok() ? std::move(report).value() : InspectReport{};
    }

    // A copy of the report's body, so it may come from a temporary report.
    template <typename T>
    static T body(const InspectReport& report) {
        const T* b = std::get_if<T>(&report.body);
        EXPECT_NE(b, nullptr) << "kind " << to_string(report.kind);
        return b != nullptr ? *b : T{};
    }

    std::uint64_t topic_id(const std::string& name) {
        std::vector<Finding> ignored;
        return read_catalog(fs_, root_, ignored).value().state.find_topic(name)->id;
    }
    fs::path orders0() { return test::partition_dir(root_, topic_id("orders"), 0); }
    fs::path first_segment() { return test::segment_files(orders0()).front(); }
    fs::path last_segment() { return test::segment_files(orders0()).back(); }

    // The checkpoint the Broker left for an orders partition's active segment.
    fs::path some_checkpoint() {
        for (std::uint32_t p = 0; p < 2; ++p) {
            const fs::path dir = test::partition_dir(root_, topic_id("orders"), p);
            for (const auto& e : fs::directory_iterator(dir)) {
                if (e.path().extension() == ".ckp") {
                    return e.path();
                }
            }
        }
        ADD_FAILURE() << "the fixture left no recovery checkpoint";
        return {};
    }

    std::vector<BatchSummary> clean_batches(const fs::path& segment) {
        return body<SegmentReport>(inspect(segment)).listed;
    }

    static Bytes file_bytes(const fs::path& path, std::uint64_t begin, std::uint64_t end) {
        std::ifstream in(path, std::ios::binary);
        in.seekg(static_cast<std::streamoff>(begin));
        std::string s(end - begin, '\0');
        in.read(s.data(), static_cast<std::streamsize>(s.size()));
        return Bytes(as_bytes(s).begin(), as_bytes(s).end());
    }

    static void write_bytes(const fs::path& path, ByteSpan bytes, bool append = false) {
        std::ofstream out(path, std::ios::binary | (append ? std::ios::app : std::ios::trunc));
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): std::byte to char
        out.write(reinterpret_cast<const char*>(bytes.data()),
                  static_cast<std::streamsize>(bytes.size()));
    }

    static JsonValue json(const InspectReport& report) {
        const auto parsed = test::parse_json(render_json(report));
        EXPECT_TRUE(parsed.has_value()) << render_json(report);
        return parsed.value_or(JsonValue{});
    }
};

// ---------------------------------------------------------------- segments

TEST_F(InspectTest, ASealedSegmentListsEveryBatchInSequence) {
    const fs::path segment = first_segment();
    const InspectReport report = inspect(segment);
    EXPECT_EQ(report.kind, InspectKind::segment);
    EXPECT_TRUE(report.clean()) << render_text(report);
    EXPECT_EQ(report.data_dir, fs::absolute(root_).lexically_normal());
    EXPECT_EQ(report.relative, fs::relative(segment, root_).generic_string());
    EXPECT_TRUE(report.locked);
    const auto& s = body<SegmentReport>(report);
    EXPECT_TRUE(s.header.complete);
    EXPECT_THAT(s.header_problem, IsEmpty());
    EXPECT_EQ(magic_text(s.header.magic), "RVSG");
    EXPECT_EQ(s.header.base_offset, test::segment_base(segment));
    ASSERT_GE(s.listed.size(), 2U);
    EXPECT_EQ(s.listed.size(), s.batches);
    EXPECT_EQ(s.listed.front().position, storage::kSegmentHeaderSize);
    for (std::size_t i = 1; i < s.listed.size(); ++i) {
        EXPECT_EQ(s.listed[i].position, s.listed[i - 1].end());
        EXPECT_EQ(s.listed[i].base_offset, s.listed[i - 1].last_offset + 1);
    }
    EXPECT_EQ(s.valid_bytes + storage::kSegmentHeaderSize, s.file_size);
    EXPECT_THAT(s.damage, IsEmpty());
    EXPECT_EQ(s.first_offset, std::optional(s.listed.front().base_offset));
    EXPECT_EQ(s.last_offset, std::optional(s.listed.back().last_offset));
}

TEST_F(InspectTest, ListingsAndRecordPreviewsAreBounded) {
    const fs::path segment = first_segment();
    const auto full = clean_batches(segment);
    ASSERT_GE(full.size(), 3U);
    const InspectReport report =
        inspect(segment, {.records = true, .preview_bytes = 4, .limit = 2});
    const auto& s = body<SegmentReport>(report);
    EXPECT_EQ(s.listed.size(), 2U);
    EXPECT_EQ(s.batches, full.size()) << "every batch is still checked";
    EXPECT_EQ(s.records_listed, 2U);
    std::size_t records = 0;
    for (const BatchSummary& b : s.listed) {
        for (const RecordSummary& r : b.records) {
            EXPECT_GE(r.offset, b.base_offset);
            EXPECT_LE(r.offset, b.last_offset);
            // 4 input bytes, each at most 4 characters escaped, then "...".
            EXPECT_LE(r.value.size(), 4U * 4 + 3);
            if (r.value_size > 4) {
                EXPECT_TRUE(r.value.ends_with("...")) << r.value;
            }
            ++records;
        }
    }
    EXPECT_EQ(records, 2U);
    const JsonValue j = json(report);
    EXPECT_TRUE(j["segment"]["listing_truncated"].boolean);
    EXPECT_TRUE(j["segment"]["listed"].items[0].has("records"));
    EXPECT_FALSE(json(inspect(segment))["segment"]["listed"].items[0].has("records"));
}

TEST_F(InspectTest, MidLogDamageIsARangeEndingAtTheNextValidBatch) {
    const fs::path segment = first_segment();
    const auto clean = clean_batches(segment);
    ASSERT_GE(clean.size(), 2U);
    test::flip_byte(segment, clean[0].position + record::kBatchHeaderSize + 10);

    const InspectReport report = inspect(segment);
    EXPECT_FALSE(report.clean());
    const auto& s = body<SegmentReport>(report);
    ASSERT_EQ(s.damage.size(), 1U) << render_text(report);
    EXPECT_EQ(s.damage[0].begin, clean[0].position);
    EXPECT_EQ(s.damage[0].end, clean[1].position);
    EXPECT_TRUE(s.damage[0].valid_batch_after);
    EXPECT_THAT(s.damage[0].reason, HasSubstr("checksum"));
    EXPECT_EQ(s.batches, clean.size() - 1) << "the walk resumes after the damage";
    EXPECT_EQ(s.listed.front().position, clean[1].position);
    EXPECT_THAT(
        report.problems.front(),
        HasSubstr(std::format("bytes [{}, {}) are damaged", clean[0].position, clean[1].position)));
}

TEST_F(InspectTest, AroundADamagedByteShowsTheRangeItsNeighboursAndTheBytes) {
    const fs::path segment = first_segment();
    const auto clean = clean_batches(segment);
    ASSERT_GE(clean.size(), 2U);
    const std::uint64_t at = clean[0].position + record::kBatchHeaderSize + 10;
    test::flip_byte(segment, at);

    const InspectReport report = inspect(segment, {.around = at, .context_bytes = 16});
    const auto& s = body<SegmentReport>(report);
    ASSERT_TRUE(s.around);
    const AroundWindow& a = *s.around;
    EXPECT_EQ(a.where, "damage");
    ASSERT_TRUE(a.damage);
    EXPECT_EQ(a.damage->begin, clean[0].position);
    EXPECT_FALSE(a.before) << "nothing valid precedes the first batch";
    ASSERT_TRUE(a.after);
    EXPECT_EQ(a.after->position, clean[1].position);
    EXPECT_EQ(a.dump_begin, at - 16);
    EXPECT_EQ(a.dump.size(), 32U);
    EXPECT_EQ(a.dump, file_bytes(segment, a.dump_begin, a.dump_begin + a.dump.size()));
    EXPECT_THAT(s.listed, IsEmpty()) << "--around replaces the listing";

    const JsonValue j = json(report);
    EXPECT_EQ(j["segment"]["around"]["where"].text, "damage");
    EXPECT_EQ(j["segment"]["around"]["dump"]["begin"].u64(), at - 16);
    EXPECT_EQ(j["segment"]["around"]["dump"]["hex"].text.size(), 64U);
    EXPECT_EQ(j["segment"]["around"]["after"]["position"].u64(), clean[1].position);
}

TEST_F(InspectTest, AroundAValidByteShowsItsBatchAndBothNeighbours) {
    const fs::path segment = first_segment();
    const auto clean = clean_batches(segment);
    ASSERT_GE(clean.size(), 3U);
    const std::uint64_t at = clean[1].position + 5;
    const AroundWindow a = *body<SegmentReport>(inspect(segment, {.around = at})).around;
    EXPECT_EQ(a.where, "batch");
    EXPECT_EQ(a.containing->position, clean[1].position);
    EXPECT_EQ(a.before->position, clean[0].position);
    EXPECT_EQ(a.after->position, clean[2].position);
    EXPECT_EQ(a.dump_begin, clean[1].position) << "the dump stays inside the batch";

    EXPECT_EQ(body<SegmentReport>(inspect(segment, {.around = 3})).around->where, "header");
    const AroundWindow end = *body<SegmentReport>(inspect(segment, {.around = 1U << 30U})).around;
    EXPECT_EQ(end.where, "end");
    EXPECT_EQ(end.before->position, clean.back().position);
}

TEST_F(InspectTest, ATruncatedSegmentEndsInATornRangeWithNothingAfterIt) {
    const fs::path segment = last_segment();
    const auto clean = clean_batches(segment);
    ASSERT_FALSE(clean.empty());
    fs::resize_file(segment, clean.back().position + 20);

    const auto& s = body<SegmentReport>(inspect(segment));
    ASSERT_EQ(s.damage.size(), 1U);
    EXPECT_EQ(s.damage[0].begin, clean.back().position);
    EXPECT_EQ(s.damage[0].end, clean.back().position + 20);
    EXPECT_FALSE(s.damage[0].valid_batch_after);
    EXPECT_THAT(s.damage[0].reason, HasSubstr("20 bytes remain"));
    EXPECT_EQ(s.batches, clean.size() - 1);
}

TEST_F(InspectTest, ADamagedHeaderIsReportedAndTheBatchesAreStillRead) {
    const fs::path segment = first_segment();
    const auto clean = clean_batches(segment);
    test::flip_byte(segment, 9);  // inside base_offset
    const InspectReport report = inspect(segment);
    const auto& s = body<SegmentReport>(report);
    EXPECT_THAT(s.header_problem, Not(IsEmpty()));
    EXPECT_NE(s.header.stored_crc, s.header.computed_crc);
    EXPECT_EQ(s.batches, clean.size());
    EXPECT_THAT(report.problems.front(), HasSubstr("header: "));
}

TEST_F(InspectTest, AFileShorterThanAHeaderSaysWhereDecodingStopped) {
    const fs::path stub = tmp_ / storage::segment_file_name(0);
    std::ofstream(stub, std::ios::binary) << std::string(10, 'R');
    const InspectReport report = inspect(stub);
    EXPECT_TRUE(report.data_dir.empty());
    EXPECT_FALSE(report.locked);
    const auto& s = body<SegmentReport>(report);
    EXPECT_FALSE(s.header.complete);
    ASSERT_TRUE(s.header.stop);
    EXPECT_EQ(s.header.stop->position, 8U);
    EXPECT_THAT(s.header.stop->reason, HasSubstr("base_offset"));
    EXPECT_THAT(s.header_problem, HasSubstr("shorter than the 32-byte header"));
    EXPECT_FALSE(report.clean());
}

// ---------------------------------------------------------------- index

TEST_F(InspectTest, ASealedSegmentsIndexAgreesWithIt) {
    const fs::path index =
        orders0() / storage::index_file_name(test::segment_base(first_segment()));
    const InspectReport report = inspect(index);
    EXPECT_EQ(report.kind, InspectKind::index);
    EXPECT_TRUE(report.clean()) << render_text(report);
    const auto& r = body<IndexReport>(report);
    EXPECT_EQ(magic_text(r.fields.magic), "RVIX");
    EXPECT_GE(r.fields.entries_present, 1U);
    EXPECT_EQ(r.fields.entries.front().position, storage::kSegmentHeaderSize);
    EXPECT_TRUE(r.agreement.segment_present);
    EXPECT_EQ(r.agreement.valid_end, r.agreement.segment_size);
}

TEST_F(InspectTest, ADamagedIndexEntryShowsBothChecksumsAndTheEntry) {
    const fs::path index =
        orders0() / storage::index_file_name(test::segment_base(first_segment()));
    test::flip_byte(index, storage::kIndexHeaderSize + 4);  // entry 0's position
    const InspectReport report = inspect(index);
    const auto& r = body<IndexReport>(report);
    EXPECT_NE(r.fields.computed_entries_crc, r.fields.stored_entries_crc);
    EXPECT_THAT(r.verdict, Not(IsEmpty()));
    EXPECT_THAT(r.agreement.problem, HasSubstr("entry 0"));
    EXPECT_FALSE(report.clean());
}

TEST_F(InspectTest, ATruncatedIndexStopsInsideItsEntries) {
    const fs::path index =
        orders0() / storage::index_file_name(test::segment_base(first_segment()));
    fs::resize_file(index, storage::kIndexHeaderSize + 5);
    const auto& r = body<IndexReport>(inspect(index));
    ASSERT_TRUE(r.fields.stop);
    EXPECT_EQ(r.fields.stop->position, storage::kIndexHeaderSize);
    EXPECT_THAT(r.fields.stop->reason, HasSubstr("entry 0 of"));
}

TEST_F(InspectTest, AnIndexThatValidatesButPointsBetweenBatchesDisagrees) {
    const fs::path segment = first_segment();
    const std::uint64_t base = test::segment_base(segment);
    storage::OffsetIndex wrong(base, 1);
    wrong.on_batch(base, storage::kSegmentHeaderSize, 8, 0);
    wrong.on_batch(base + 1, storage::kSegmentHeaderSize + 8, 8, 0);
    const fs::path index = orders0() / storage::index_file_name(base);
    write_bytes(index, wrong.encode(static_cast<std::uint32_t>(fs::file_size(segment))));
    const auto& r = body<IndexReport>(inspect(index));
    EXPECT_THAT(r.verdict, IsEmpty()) << "the decoder alone accepts it";
    EXPECT_THAT(r.agreement.problem, HasSubstr("entry"));
}

// ---------------------------------------------------------------- checkpoint

TEST_F(InspectTest, TheActiveSegmentsCheckpointAgreesWithIt) {
    const fs::path ckp = some_checkpoint();
    const InspectReport report = inspect(ckp);
    EXPECT_EQ(report.kind, InspectKind::checkpoint);
    EXPECT_TRUE(report.clean()) << render_text(report);
    const auto& r = body<CheckpointReport>(report);
    EXPECT_TRUE(r.for_active_segment);
    EXPECT_EQ(magic_text(r.fields.magic), "RVCK");
    EXPECT_LE(r.fields.durable_size, r.agreement.segment_size);
}

TEST_F(InspectTest, ACheckpointWhoseDurablePrefixIsGoneSaysSo) {
    const fs::path ckp = some_checkpoint();
    const auto durable = body<CheckpointReport>(inspect(ckp)).fields.durable_size;
    ASSERT_GT(durable, storage::kSegmentHeaderSize);
    fs::resize_file(fs::path(ckp).replace_extension(".log"), durable - 1);
    const InspectReport report = inspect(ckp);
    EXPECT_THAT(body<CheckpointReport>(report).agreement.problem,
                HasSubstr("before the durable size"));
    EXPECT_FALSE(report.clean());
}

TEST_F(InspectTest, ACheckpointForASealedSegmentIsStale) {
    const fs::path ckp = some_checkpoint();
    const fs::path dir = ckp.parent_path();
    const fs::path stale =
        dir / storage::checkpoint_file_name(test::segment_base(test::segment_files(dir).front()));
    ASSERT_NE(stale, ckp) << "the partition needs a sealed segment";
    fs::copy_file(ckp, stale);
    const InspectReport report = inspect(stale);
    const auto& r = body<CheckpointReport>(report);
    EXPECT_FALSE(r.for_active_segment);
    EXPECT_THAT(r.verdict, Not(IsEmpty())) << "its base offset is another segment's";
    EXPECT_FALSE(report.clean());
}

// ---------------------------------------------------------------- REPAIR

// Interrupting a real repair at every point leaves an intent whose steps
// inspect judges exactly as resuming the repair does.
TEST_F(InspectTest, AnInterruptedRepairsStepsAreJudgedAsResumingJudgesThem) {
    std::size_t interrupted = 0;
    for (std::uint64_t crash_after = 1;; ++crash_after) {
        SCOPED_TRACE(std::format("crash after {} mutating operations", crash_after));
        const fs::path data = tmp_ / std::format("repair-{}", crash_after);
        test::copy_template(data);
        std::vector<Finding> ignored;
        const auto id = read_catalog(fs_, data, ignored).value().state.find_topic("orders")->id;
        const fs::path dir = test::partition_dir(data, id, 0);
        const fs::path segment = test::segment_files(dir).front();
        test::flip_byte(segment, storage::kSegmentHeaderSize + record::kBatchHeaderSize + 10);
        const fs::path quarantine = tmp_ / std::format("quarantine-{}", crash_after);

        const auto plan = storage::plan_partition_repair(fs_, dir);
        ASSERT_TRUE(plan.ok() && plan->needed());
        test::FaultInjectionFileSystem faulty(fs_);
        faulty.crash_after(crash_after);
        if (storage::apply_partition_repair(faulty, dir, *plan, quarantine).ok()) {
            break;  // got through: every interruption point has been tried
        }
        if (!fs::exists(dir / storage::kRepairIntentName)) {
            continue;  // interrupted before the intent was durable
        }
        const InspectReport report = inspect(dir / storage::kRepairIntentName);
        const auto& r = body<RepairIntentReport>(report);
        ASSERT_THAT(r.verdict, IsEmpty());
        EXPECT_EQ(r.steps.size(), plan->steps.size());
        EXPECT_EQ(r.blocked, 0U) << render_text(report);
        EXPECT_FALSE(report.clean()) << "a pending repair is a problem";
        EXPECT_EQ(r.fields.quarantine, std::optional(quarantine.string()));

        const auto resumed_plan = storage::plan_partition_repair(fs_, dir);
        ASSERT_TRUE(resumed_plan.ok() && resumed_plan->interrupted);
        const auto outcome = storage::apply_partition_repair(fs_, dir, *resumed_plan, {});
        ASSERT_TRUE(outcome.ok()) << outcome.error().to_string();
        EXPECT_EQ(outcome->steps_already_done, r.done);
        EXPECT_EQ(outcome->steps_run, r.pending);
        ++interrupted;
        ASSERT_LT(crash_after, 500U) << "the repair never completed";
    }
    EXPECT_GE(interrupted, 2U) << "too few interruption points left an intent";
}

TEST_F(InspectTest, ADamagedIntentIsListedWithoutStatusAndATruncatedOneStops) {
    const fs::path dir = orders0();
    test::flip_byte(first_segment(), storage::kSegmentHeaderSize + record::kBatchHeaderSize + 10);
    const auto plan = storage::plan_partition_repair(fs_, dir).value();
    const Bytes encoded =
        storage::encode_repair_intent({.quarantine = (tmp_ / "q").string(), .steps = plan.steps});
    const fs::path intent = dir / storage::kRepairIntentName;
    write_bytes(intent, encoded);
    const auto& intact = body<RepairIntentReport>(inspect(intent));
    EXPECT_THAT(intact.verdict, IsEmpty());
    EXPECT_EQ(intact.pending + intact.done, plan.steps.size());

    test::flip_byte(intent, encoded.size() - 8);
    const auto& damaged = body<RepairIntentReport>(inspect(intent));
    EXPECT_THAT(damaged.verdict, HasSubstr("checksum"));
    EXPECT_NE(damaged.fields.stored_crc, damaged.fields.computed_crc);
    ASSERT_EQ(damaged.steps.size(), plan.steps.size());
    EXPECT_FALSE(damaged.steps.front().status);

    write_bytes(intent, ByteSpan(encoded).first(encoded.size() - 30));
    const auto& cut = body<RepairIntentReport>(inspect(intent));
    ASSERT_TRUE(cut.fields.stop);
    EXPECT_THAT(cut.fields.stop->reason, HasSubstr("step"));
}

// ---------------------------------------------------------------- catalog

TEST_F(InspectTest, TheSnapshotShowsTheCatalogItHolds) {
    const InspectReport report = inspect(root_ / "meta" / "snapshot");
    EXPECT_EQ(report.kind, InspectKind::snapshot);
    EXPECT_TRUE(report.clean()) << render_text(report);
    const auto& r = body<SnapshotReport>(report);
    EXPECT_EQ(magic_text(r.header.magic), "RVSN");
    EXPECT_GE(r.topic_count, 4U);
    EXPECT_GE(r.position_count, 1U);
    const auto orders = std::find_if(r.topics.begin(), r.topics.end(),
                                     [](const TopicSummary& t) { return t.name == "orders"; });
    ASSERT_NE(orders, r.topics.end());
    EXPECT_EQ(orders->partitions, 2U);
    EXPECT_EQ(orders->durability, "fsync");
}

TEST_F(InspectTest, ADamagedOrTruncatedSnapshotIsNamedAndMeasured) {
    const fs::path snapshot = root_ / "meta" / "snapshot";
    test::flip_byte(snapshot, kSnapshotHeaderSize + 3);
    const InspectReport damaged = inspect(snapshot);
    const auto& d = body<SnapshotReport>(damaged);
    EXPECT_NE(d.header.stored_payload_crc, d.header.computed_payload_crc);
    EXPECT_THAT(d.verdict, Not(IsEmpty()));
    EXPECT_THAT(damaged.problems.back(), HasSubstr("rivetd refuses to start"));

    fs::resize_file(snapshot, kSnapshotHeaderSize + 2);
    const auto& t = body<SnapshotReport>(inspect(snapshot));
    ASSERT_TRUE(t.header.stop);
    EXPECT_THAT(t.header.stop->reason, HasSubstr("the payload declares"));
    EXPECT_EQ(t.header.payload_present, 2U);
}

TEST_F(InspectTest, TheMetadataLogListsEveryEntryDecoded) {
    EXPECT_EQ(inspect(root_ / "meta" / "log" / "").kind, InspectKind::metadata_log)
        << "a trailing slash names the same directory";
    const InspectReport report = inspect(root_ / "meta" / "log");
    EXPECT_EQ(report.kind, InspectKind::metadata_log);
    EXPECT_TRUE(report.clean()) << render_text(report);
    const auto& r = body<MetadataLogReport>(report);
    EXPECT_GT(r.entries, 0U);
    EXPECT_EQ(r.listed.size(), r.entries);
    EXPECT_FALSE(r.first_undecodable);
    for (const MetadataEntrySummary& e : r.listed) {
        EXPECT_TRUE(e.decodes) << e.summary;
        EXPECT_NE(e.type_name, "unknown");
    }
    // The fixture's commits are the newest entries: compaction kept them.
    EXPECT_TRUE(std::any_of(r.listed.begin(), r.listed.end(), [](const MetadataEntrySummary& e) {
        return e.type_name == "offsets_committed" && e.summary.starts_with("group \"billing\"");
    }));
    EXPECT_GT(r.log_start_offset, 0U) << "entries below the snapshot were compacted away";
    EXPECT_EQ(r.log_end_offset - r.log_start_offset, r.entries);
}

TEST_F(InspectTest, AnEntryOfAnUnknownTypeIsWhereReplayStops) {
    const fs::path log = root_ / "meta" / "log";
    const std::uint64_t end = body<MetadataLogReport>(inspect(log)).log_end_offset;
    // A well-formed batch whose entry has type 99, appended to the active
    // metadata-log segment.
    const std::string value = std::string("\x63\x00", 2) + "from the future";
    record::BatchBuilder builder(format_limits());
    ASSERT_TRUE(builder.add({.value = as_bytes(value), .timestamp_ms = 1}).ok());
    const Bytes batch = builder.finish(end);
    write_bytes(test::segment_files(log).back(), batch, /*append=*/true);

    const InspectReport report = inspect(log);
    const auto& r = body<MetadataLogReport>(report);
    ASSERT_TRUE(r.first_undecodable);
    EXPECT_EQ(r.first_undecodable->offset, end);
    EXPECT_EQ(r.first_undecodable->type, 99U);
    EXPECT_EQ(r.first_undecodable->type_name, "unknown");
    EXPECT_THAT(report.problems.back(), HasSubstr(std::format("offset {}", end)));
}

TEST_F(InspectTest, FormatIsComparedWithWhatThisBuildReads) {
    EXPECT_TRUE(inspect(root_ / "FORMAT").clean());
    std::ofstream(root_ / "FORMAT", std::ios::trunc) << "rivet-data-directory 2\n";
    const InspectReport report = inspect(root_ / "FORMAT");
    const auto& r = body<FormatReport>(report);
    EXPECT_FALSE(r.matches);
    EXPECT_EQ(r.content, "rivet-data-directory 2\\n");
    EXPECT_THAT(report.problems.front(), HasSubstr("this build reads"));
}

// ---------------------------------------------------------------- the tool

TEST_F(InspectTest, ADirectoryHeldByRivetdIsRefusedUnlessNoLock) {
    const test::LockHolder rivetd(root_);
    const auto refused = inspect_path(fs_, first_segment(), {});
    ASSERT_FALSE(refused.ok());
    EXPECT_EQ(refused.code(), ErrorCode::unavailable);
    EXPECT_THAT(refused.error().message(), HasSubstr("--no-lock"));
    const InspectReport report = inspect(first_segment(), {.take_lock = false});
    EXPECT_FALSE(report.locked);
    EXPECT_TRUE(report.clean());
}

TEST_F(InspectTest, AFileNamedOtherwiseNeedsItsKindGiven) {
    const fs::path copy = tmp_ / "segment.bak";
    fs::copy_file(first_segment(), copy);
    const auto unknown = inspect_path(fs_, copy, {});
    ASSERT_FALSE(unknown.ok());
    EXPECT_EQ(unknown.code(), ErrorCode::invalid_argument);
    EXPECT_THAT(unknown.error().message(), HasSubstr("--as"));

    const InspectReport report = inspect(copy, {.kind = InspectKind::segment});
    EXPECT_TRUE(report.data_dir.empty());
    EXPECT_EQ(report.relative, copy.string());
    const auto& s = body<SegmentReport>(report);
    EXPECT_FALSE(s.name_base_offset);
    EXPECT_THAT(s.header_problem, IsEmpty());
    EXPECT_GT(s.batches, 0U);
}

TEST_F(InspectTest, OptionsThatDoNotApplyAreRefused) {
    const fs::path index =
        orders0() / storage::index_file_name(test::segment_base(first_segment()));
    EXPECT_EQ(inspect_path(fs_, index, {.around = 40}).code(), ErrorCode::invalid_argument);
    EXPECT_EQ(inspect_path(fs_, index, {.records = true}).code(), ErrorCode::invalid_argument);
    EXPECT_EQ(inspect_path(fs_, first_segment(), {.preview_bytes = kMaxPreviewBytes + 1}).code(),
              ErrorCode::invalid_argument);
    EXPECT_EQ(inspect_path(fs_, tmp_ / "missing.log", {}).code(), ErrorCode::not_found);
}

TEST_F(InspectTest, EveryKindRendersAsJsonWithItsBodyAndNothingIsModified) {
    const auto before = test::snapshot_tree(root_);
    const fs::path segment = first_segment();
    const std::vector<std::pair<fs::path, std::string>> paths{
        {segment, "segment"},
        {orders0() / storage::index_file_name(test::segment_base(segment)), "index"},
        {some_checkpoint(), "checkpoint"},
        {root_ / "meta" / "snapshot", "snapshot"},
        {root_ / "meta" / "log", "metadata_log"},
        {root_ / "FORMAT", "format"},
    };
    for (const auto& [path, key] : paths) {
        SCOPED_TRACE(path.string());
        const InspectReport report = inspect(path, {.records = key == "segment"});
        const JsonValue j = json(report);
        EXPECT_EQ(j.keys(), (std::vector<std::string>{"schema_version", "tool", "path", "data_dir",
                                                      "relative", "locked", "kind", "clean",
                                                      "problems", key}));
        EXPECT_EQ(j["tool"].text, "rivet-admin inspect");
        EXPECT_TRUE(j["clean"].boolean);
        EXPECT_TRUE(j[key].is(JsonValue::Type::object));
        EXPECT_THAT(render_text(report), HasSubstr("well-formed and consistent"));
    }
    EXPECT_EQ(test::snapshot_tree(root_), before) << "inspect never writes";
}

}  // namespace
}  // namespace rivet::operations

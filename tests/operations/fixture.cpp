#include "operations/fixture.hpp"

#include <algorithm>
#include <chrono>
#include <fstream>
#include <future>
#include <iterator>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include <asio/co_spawn.hpp>
#include <asio/use_future.hpp>
#include <gtest/gtest.h>

#include "base/clock.hpp"
#include "broker/broker.hpp"
#include "io/file_system.hpp"
#include "record/batch_builder.hpp"
#include "record/batch_format.hpp"
#include "storage/segment.hpp"
#include "support/temp_dir.hpp"

namespace rivet::test {
namespace {

namespace fs = std::filesystem;
using namespace std::chrono_literals;

broker::BrokerConfig config_for(const fs::path& root, bool create) {
    broker::BrokerConfig c;
    c.data_dir = root;
    c.create_data_dir = create;
    c.storage_threads = 2;
    c.catalog.snapshot_after_bytes = 2048;
    c.catalog.metadata_segment_bytes = 1024;
    c.partition.maintenance_interval = 20ms;
    return c;
}

template <typename T>
T run(broker::Broker& b, asio::awaitable<T> coro) {
    return asio::co_spawn(b.blocking_executor(), std::move(coro), asio::use_future).get();
}

Bytes padded_batch(const std::string& prefix, int first, int count,
                   record::Compression compression = record::Compression::none) {
    record::BatchBuilder builder{record::BatchLimits{}, compression};
    std::vector<std::string> values;
    values.reserve(static_cast<std::size_t>(count));
    for (int i = 0; i < count; ++i) {
        values.push_back(prefix + "-" + std::to_string(first + i) + "-" + std::string(40, 'x'));
    }
    for (const std::string& v : values) {
        // Real timestamps: the default seven-day time retention must keep them.
        EXPECT_TRUE(
            builder.add({.value = as_bytes(v), .timestamp_ms = system_clock().wall_time_ms()})
                .ok());
    }
    return builder.finish();
}

catalog::TopicConfig small(storage::Durability durability) {
    catalog::TopicConfig c;
    c.durability = durability;
    c.segment_bytes = 1024;
    return c;
}

}  // namespace

void populate_data_directory(const fs::path& root) {
    broker::BrokerRecovery recovery;
    auto opened = broker::Broker::open(config_for(root, true), system_clock(), recovery);
    ASSERT_TRUE(opened.ok()) << opened.error().to_string();
    broker::Broker& b = **opened;
    b.start();

    catalog::TopicConfig logs = small(storage::Durability::fsync);
    logs.retention_bytes = 2048;
    for (const auto& [name, partitions, config] :
         {std::tuple{"orders", 2U, small(storage::Durability::fsync)},
          std::tuple{"events", 1U, small(storage::Durability::os_buffered)},
          std::tuple{"logs", 1U, logs},
          std::tuple{"zipped", 1U, small(storage::Durability::fsync)}}) {
        const auto created = run(b, b.create_topic(name, partitions, config));
        ASSERT_TRUE(created.ok()) << created.error().to_string();
    }
    for (int i = 0; i < 30; ++i) {
        ASSERT_TRUE(run(b, b.publish("orders", 0, padded_batch("o0", 3 * i, 3))).ok());
    }
    for (int i = 0; i < 10; ++i) {
        ASSERT_TRUE(run(b, b.publish("orders", 1, padded_batch("o1", 2 * i, 2))).ok());
    }
    for (int i = 0; i < 12; ++i) {
        ASSERT_TRUE(run(b, b.publish("events", 0, padded_batch("e", i, 1))).ok());
    }
    {
        // Keys and headers, for export.
        record::BatchBuilder builder{record::BatchLimits{}};
        const std::vector<record::HeaderInput> headers{{.name = "trace", .value = as_bytes("abc")},
                                                       {.name = "empty", .value = {}}};
        ASSERT_TRUE(builder
                        .add({.key = as_bytes("user-7"),
                              .value = as_bytes("keyed"),
                              .headers = headers,
                              .timestamp_ms = system_clock().wall_time_ms()})
                        .ok());
        ASSERT_TRUE(run(b, b.publish("events", 0, builder.finish())).ok());
    }
    for (int i = 0; i < 40; ++i) {
        ASSERT_TRUE(run(b, b.publish("logs", 0, padded_batch("l", 3 * i, 3))).ok());
    }
    for (int i = 0; i < 12; ++i) {
        ASSERT_TRUE(
            run(b, b.publish("zipped", 0, padded_batch("z", 4 * i, 4, record::Compression::zstd)))
                .ok());
    }

    // Enough commits to roll the metadata log and snapshot it.
    const auto billing = b.join_group("billing", "", {"orders"}, 10s);
    ASSERT_TRUE(billing.ok()) << billing.error().to_string();
    for (std::uint64_t i = 1; i <= 30; ++i) {
        const Status committed =
            run(b, b.commit_offsets("billing", billing->member_id, billing->generation,
                                    {{"orders", 0, std::min<std::uint64_t>(i, 90), "m"},
                                     {"orders", 1, std::min<std::uint64_t>(i / 2, 20), ""}}));
        ASSERT_TRUE(committed.ok()) << committed.error().to_string();
    }
    const auto audit = b.join_group("audit", "", {"events"}, 10s);
    ASSERT_TRUE(audit.ok());
    ASSERT_TRUE(run(b, b.commit_offsets("audit", audit->member_id, audit->generation,
                                        {{"events", 0, 4, "a"}}))
                    .ok());

    // Wait for size retention to remove the oldest "logs" segments.
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    while (b.describe_topic("logs").value().partitions[0].offsets.log_start_offset == 0) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "retention never ran";
        std::this_thread::sleep_for(20ms);
    }
    b.shutdown();
}

LogicalState read_logical_state(const fs::path& root) {
    LogicalState state;
    broker::BrokerRecovery recovery;
    auto opened = broker::Broker::open(config_for(root, false), system_clock(), recovery);
    EXPECT_TRUE(opened.ok()) << opened.error().to_string();
    if (!opened.ok()) {
        return state;
    }
    broker::Broker& b = **opened;
    b.start();
    for (const catalog::TopicInfo& topic : b.list_topics("")) {
        state.topics.emplace(topic.name, topic);
        const auto description = b.describe_topic(topic.name).value();
        for (const broker::PartitionStatus& p : description.partitions) {
            EXPECT_EQ(p.state, storage::PartitionState::healthy) << topic.name << "/" << p.index;
            LogicalState::Partition& out = state.partitions[{topic.name, p.index}];
            out.log_start_offset = p.offsets.log_start_offset;
            out.high_watermark = p.offsets.high_watermark;
            for (std::uint64_t at = out.log_start_offset; at < out.high_watermark;) {
                const auto fetched =
                    run(b, b.fetch(topic.name, p.index, at, 1U << 20U, 0ms, 16U << 20U));
                EXPECT_TRUE(fetched.ok()) << fetched.error().to_string();
                if (!fetched.ok() || fetched->batches.empty()) {
                    break;
                }
                out.batches.insert(out.batches.end(), fetched->batches.begin(),
                                   fetched->batches.end());
                // Advance past the last whole batch returned.
                std::size_t pos = 0;
                std::uint64_t next = at;
                while (pos < fetched->batches.size()) {
                    const auto h = record::decode_batch_header(
                        ByteSpan(fetched->batches).subspan(pos),
                        record::BatchLimits::kMaxBatchBytesCap, ErrorCode::corrupt_data);
                    EXPECT_TRUE(h.ok());
                    if (!h.ok()) {
                        return state;
                    }
                    next = h->next_offset();
                    pos += h->batch_length;
                }
                at = next;
            }
        }
    }
    for (const std::string& group : kFixtureGroups) {
        const auto committed = b.fetch_committed_offsets(group, {});
        EXPECT_TRUE(committed.ok());
        for (const broker::CommittedEntry& e :
             committed.ok() ? *committed : std::vector<broker::CommittedEntry>{}) {
            if (e.offset) {
                state.positions[{group, e.topic, e.partition}] = {*e.offset, e.metadata};
            }
        }
    }
    b.shutdown();
    return state;
}

std::map<std::string, std::string> snapshot_tree(const fs::path& root) {
    std::map<std::string, std::string> out;
    for (const auto& entry : fs::recursive_directory_iterator(root)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        std::ifstream in(entry.path(), std::ios::binary);
        out[fs::relative(entry.path(), root).generic_string()] =
            std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    }
    return out;
}

fs::path partition_dir(const fs::path& root, std::uint64_t topic_id, std::uint32_t partition) {
    return root / "topics" / std::to_string(topic_id) / std::to_string(partition);
}

std::uint64_t segment_base(const fs::path& segment) {
    const auto base = storage::parse_segment_file_name(segment.filename().string());
    EXPECT_TRUE(base.has_value()) << segment << " is not a segment file";
    return base.value_or(0);
}

std::vector<fs::path> segment_files(const fs::path& dir) {
    std::vector<fs::path> out;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().extension() == ".log") {
            out.push_back(entry.path());
        }
    }
    std::sort(out.begin(), out.end());
    return out;
}

const fs::path& template_data_directory() {
    // Lives until the process exits; TempDir removes it then.
    static TempDir dir("rivet-ops-template");
    static const fs::path root = [] {
        const fs::path r = dir / "data";
        populate_data_directory(r);
        return r;
    }();
    return root;
}

void copy_template(const fs::path& to) {
    fs::copy(template_data_directory(), to, fs::copy_options::recursive);
}

LockHolder::LockHolder(const fs::path& data_dir) {
    int ready[2];
    int release[2];
    if (::pipe(ready) != 0 || ::pipe(release) != 0) {
        ADD_FAILURE() << "pipe failed";
        return;
    }
    pid_ = ::fork();
    if (pid_ == 0) {
        ::close(ready[0]);
        ::close(release[1]);
        auto lock = io::posix_file_system().lock_exclusive(data_dir / "LOCK");
        const char state = lock.ok() ? 'y' : 'n';
        (void)!::write(ready[1], &state, 1);
        char ignored = 0;
        (void)!::read(release[0], &ignored, 1);  // returns when the parent closes its end
        ::_exit(0);
    }
    ::close(ready[1]);
    ::close(release[0]);
    release_fd_ = release[1];
    char state = 0;
    if (::read(ready[0], &state, 1) != 1 || state != 'y') {
        ADD_FAILURE() << "the lock holder could not take the lock";
    }
    ::close(ready[0]);
}

LockHolder::~LockHolder() {
    if (release_fd_ >= 0) {
        ::close(release_fd_);
    }
    if (pid_ > 0) {
        int status = 0;
        (void)::waitpid(pid_, &status, 0);
    }
}

}  // namespace rivet::test

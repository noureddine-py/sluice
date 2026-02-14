#pragma once

// Builds partition directories with known damage for the repair tests.

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "storage/partition_log.hpp"
#include "storage/segment.hpp"
#include "storage/segment_format.hpp"
#include "support/batches.hpp"
#include "support/manual_clock.hpp"
#include "support/temp_dir.hpp"

namespace rivet::storage::test_repair {

namespace fs = std::filesystem;

struct BatchLocation {
    std::uint64_t position = 0;
    std::uint64_t length = 0;
    std::uint64_t base_offset = 0;
    std::uint32_t records = 0;

    [[nodiscard]] std::uint64_t end() const { return position + length; }
    [[nodiscard]] std::uint64_t next_offset() const { return base_offset + records; }
};

inline Bytes read_bytes(const fs::path& path) {
    std::ifstream in(path, std::ios::binary);
    std::vector<char> raw((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    Bytes out(raw.size());
    std::transform(raw.begin(), raw.end(), out.begin(),
                   [](char c) { return static_cast<std::byte>(c); });
    return out;
}

inline void write_bytes(const fs::path& path, ByteSpan data) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(reinterpret_cast<const char*>(data.data()),
              static_cast<std::streamsize>(data.size()));
}

// The batches of an undamaged segment file, in order.
inline std::vector<BatchLocation> batches_of(const fs::path& segment) {
    const Bytes data = read_bytes(segment);
    std::vector<BatchLocation> out;
    for (std::uint64_t pos = kSegmentHeaderSize; pos < data.size();) {
        const auto header =
            record::decode_batch_header(ByteSpan(data).subspan(pos, record::kBatchHeaderSize),
                                        kScanBatchLimit, ErrorCode::corrupt_data);
        if (!header.ok()) {
            ADD_FAILURE() << "test setup: undecodable batch in " << segment;
            break;
        }
        out.push_back(BatchLocation{.position = pos,
                                    .length = header->batch_length,
                                    .base_offset = header->base_offset,
                                    .records = header->record_count});
        pos += header->batch_length;
    }
    return out;
}

// Flips one bit of the byte at `position`.
inline void flip(const fs::path& path, std::uint64_t position) {
    Bytes data = read_bytes(path);
    ASSERT_LT(position, data.size());
    data[position] ^= std::byte{0x10};
    write_bytes(path, data);
}

class PartitionFixture : public ::testing::Test {
  protected:
    io::FileSystem& fs_ = io::posix_file_system();
    test::TempDir root_;
    fs::path dir_ = root_.path() / "partition";
    test::ManualClock clock_;
    // os_buffered: the tests damage files after the log is closed, so syncing
    // every batch would only slow them down. Segments are still sealed and
    // indexed exactly as in fsync mode.
    PartitionConfig config_{
        .segment_bytes = 1024, .index_interval_bytes = 256, .durability = Durability::os_buffered};

    void SetUp() override { fs::create_directories(dir_); }

    std::unique_ptr<PartitionLog> open(PartitionRecovery* recovery = nullptr) {
        PartitionRecovery local;
        auto log =
            PartitionLog::open(fs_, dir_, config_, clock_, recovery != nullptr ? *recovery : local);
        EXPECT_TRUE(log.ok()) << log.error().to_string();
        return std::move(log).value();
    }

    // `batches` batches of 4 records each; the log is closed afterwards so
    // its files are complete and sealed segments have indexes.
    void fill(int batches) {
        auto log = open();
        for (int i = 0; i < batches; ++i) {
            Bytes batch = test::make_numbered_batch(0, 4, "v", clock_.wall_time_ms());
            ASSERT_TRUE(log->append(batch, test::header_of(batch)).ok());
        }
        ASSERT_TRUE(log->sync().ok());
    }

    // Appends batches until the active segment holds at least `min_batches`
    // (or rolls, which starts a new one); returns the log end offset.
    std::uint64_t top_up_active(std::size_t min_batches) {
        for (;;) {
            const std::vector<std::uint64_t> segs = bases();
            if (!segs.empty() && batches_of(segment(segs.back())).size() >= min_batches) {
                break;
            }
            fill(1);
        }
        auto log = open();
        return log->offsets().log_end_offset;
    }

    [[nodiscard]] std::vector<std::uint64_t> bases() const {
        std::vector<std::uint64_t> out;
        for (const auto& entry : fs::directory_iterator(dir_)) {
            if (const auto base = parse_segment_file_name(entry.path().filename().string())) {
                out.push_back(*base);
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    }

    [[nodiscard]] fs::path segment(std::uint64_t base) const {
        return dir_ / segment_file_name(base);
    }

    // Every visible offset, following next_offset from the log start.
    std::vector<std::uint64_t> read_all(const PartitionLog& log) {
        std::vector<std::uint64_t> out;
        for (std::uint64_t at = log.offsets().log_start_offset;;) {
            const auto r = log.read(at, 300);
            EXPECT_TRUE(r.ok()) << r.error().to_string();
            if (!r.ok() || r->data.empty()) {
                break;
            }
            for (const std::uint64_t o : test::offsets_in(r->data)) {
                if (o >= at) {
                    out.push_back(o);
                }
            }
            at = r->next_offset;
        }
        return out;
    }

    static std::vector<std::uint64_t> range(std::uint64_t from, std::uint64_t to) {
        std::vector<std::uint64_t> out;
        for (std::uint64_t o = from; o < to; ++o) {
            out.push_back(o);
        }
        return out;
    }

    static std::vector<std::uint64_t> without(std::vector<std::uint64_t> all, std::uint64_t from,
                                              std::uint64_t to) {
        std::erase_if(all, [&](std::uint64_t o) { return o >= from && o < to; });
        return all;
    }
};

}  // namespace rivet::storage::test_repair

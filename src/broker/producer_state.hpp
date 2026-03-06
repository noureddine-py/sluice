#pragma once

// Per-partition producer deduplication state (docs/contracts/delivery.md
// section 7). Pure logic: the partition worker owns one table per partition
// and uses it only on its strand, so the check-then-append sequence is atomic.
//
// For each producer the table remembers the last `window_batches` batches
// (sequence -> assigned offsets). A batch whose sequence is in the window is a
// duplicate and is answered with the original offsets; the next sequence is
// appended; anything else is rejected without effect.

#include <chrono>
#include <cstdint>
#include <deque>
#include <map>
#include <span>

#include <rivet/error.hpp>

#include "base/clock.hpp"
#include "record/batch_format.hpp"
#include "storage/segment.hpp"

namespace rivet::broker {

struct ProducerLimits {
    std::size_t window_batches = 5;
    std::size_t max_producers = 1000;
    std::chrono::milliseconds idle_expiry{std::chrono::hours(1)};
};

struct DedupDecision {
    bool duplicate = false;
    // For duplicates: the offsets the original batch received.
    std::uint64_t base_offset = 0;
    std::uint32_t record_count = 0;
};

class ProducerStateTable {
  public:
    explicit ProducerStateTable(ProducerLimits limits = {}) : limits_(limits) {}

    // Classifies a batch. Errors, none of which change the table:
    //   unknown_producer  no state for the producer and the sequence is not 0,
    //                     or the sequence is older than the window;
    //   fenced            the producer epoch is older than the one recorded;
    //   invalid_argument  a sequence gap, or a sequence reused for a batch
    //                     with a different record count.
    [[nodiscard]] Result<DedupDecision> check(const record::ProducerInfo& producer,
                                              std::uint32_t record_count) const;

    // Records an appended batch. May evict the least recently used producer
    // to stay within max_producers.
    void record(const record::ProducerInfo& producer, std::uint64_t base_offset,
                std::uint32_t record_count, MonoTime now);

    // Rebuilds from the producer batches found by recovery, in offset order.
    void rebuild(std::span<const storage::ProducerBatch> batches, MonoTime now);

    // Every batch the table holds, as recovery would present it, in offset
    // order: the deduplication state a recovery checkpoint records.
    [[nodiscard]] std::vector<storage::ProducerBatch> batches() const;

    // Forgets producers idle for longer than idle_expiry; returns how many.
    std::size_t expire(MonoTime now);

    [[nodiscard]] std::size_t size() const noexcept { return producers_.size(); }

  private:
    struct Entry {
        std::uint32_t sequence = 0;
        std::uint64_t base_offset = 0;
        std::uint32_t record_count = 0;
    };
    struct Producer {
        std::uint16_t epoch = 0;
        std::deque<Entry> window;  // ascending sequence, at most window_batches
        MonoTime last_used{};
    };

    ProducerLimits limits_;
    std::map<std::uint64_t, Producer> producers_;
};

}  // namespace rivet::broker

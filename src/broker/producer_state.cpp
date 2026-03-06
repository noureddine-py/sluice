#include "broker/producer_state.hpp"

#include <algorithm>

#include "base/try.hpp"

namespace rivet::broker {

Result<DedupDecision> ProducerStateTable::check(const record::ProducerInfo& producer,
                                                std::uint32_t record_count) const {
    const auto it = producers_.find(producer.producer_id);
    if (it == producers_.end()) {
        if (producer.base_sequence != 0) {
            return make_error(ErrorCode::unknown_producer,
                              "producer {} has no recorded state on this partition and sequence "
                              "{} is not 0; its earlier batches cannot be checked for duplicates",
                              producer.producer_id, producer.base_sequence);
        }
        return DedupDecision{};
    }
    const Producer& p = it->second;
    if (producer.producer_epoch < p.epoch) {
        return make_error(ErrorCode::fenced, "producer {} epoch {} is older than epoch {}",
                          producer.producer_id, producer.producer_epoch, p.epoch);
    }
    if (producer.producer_epoch > p.epoch) {
        // A new epoch restarts the sequence.
        if (producer.base_sequence != 0) {
            return make_error(ErrorCode::invalid_argument,
                              "producer {} epoch {} must start at sequence 0, not {}",
                              producer.producer_id, producer.producer_epoch,
                              producer.base_sequence);
        }
        return DedupDecision{};
    }
    const Entry& last = p.window.back();
    if (producer.base_sequence == last.sequence + 1) {
        return DedupDecision{};
    }
    if (producer.base_sequence > last.sequence) {
        return make_error(ErrorCode::invalid_argument,
                          "producer {} sequence gap: expected {}, got {}", producer.producer_id,
                          last.sequence + 1, producer.base_sequence);
    }
    const auto found = std::find_if(p.window.begin(), p.window.end(), [&](const Entry& e) {
        return e.sequence == producer.base_sequence;
    });
    if (found == p.window.end()) {
        return make_error(ErrorCode::unknown_producer,
                          "producer {} sequence {} is older than the deduplication window",
                          producer.producer_id, producer.base_sequence);
    }
    if (found->record_count != record_count) {
        return make_error(ErrorCode::invalid_argument,
                          "producer {} reused sequence {} for a batch of {} records (original had "
                          "{})",
                          producer.producer_id, producer.base_sequence, record_count,
                          found->record_count);
    }
    return DedupDecision{
        .duplicate = true, .base_offset = found->base_offset, .record_count = found->record_count};
}

void ProducerStateTable::record(const record::ProducerInfo& producer, std::uint64_t base_offset,
                                std::uint32_t record_count, MonoTime now) {
    auto it = producers_.find(producer.producer_id);
    if (it == producers_.end()) {
        if (producers_.size() >= limits_.max_producers) {
            const auto lru = std::min_element(producers_.begin(), producers_.end(),
                                              [](const auto& a, const auto& b) {
                                                  return a.second.last_used < b.second.last_used;
                                              });
            producers_.erase(lru);
        }
        it = producers_.emplace(producer.producer_id, Producer{}).first;
    }
    Producer& p = it->second;
    if (producer.producer_epoch != p.epoch) {
        p.epoch = producer.producer_epoch;
        p.window.clear();
    }
    p.window.push_back(Entry{producer.base_sequence, base_offset, record_count});
    while (p.window.size() > limits_.window_batches) {
        p.window.pop_front();
    }
    p.last_used = now;
}

void ProducerStateTable::rebuild(std::span<const storage::ProducerBatch> batches, MonoTime now) {
    producers_.clear();
    for (const storage::ProducerBatch& b : batches) {
        record(b.producer, b.base_offset, b.record_count, now);
    }
}

std::vector<storage::ProducerBatch> ProducerStateTable::batches() const {
    std::vector<storage::ProducerBatch> out;
    for (const auto& [id, producer] : producers_) {
        for (const Entry& e : producer.window) {
            out.push_back(storage::ProducerBatch{.producer = {.producer_id = id,
                                                              .producer_epoch = producer.epoch,
                                                              .base_sequence = e.sequence},
                                                 .base_offset = e.base_offset,
                                                 .record_count = e.record_count});
        }
    }
    std::sort(out.begin(), out.end(),
              [](const storage::ProducerBatch& a, const storage::ProducerBatch& b) {
                  return a.base_offset < b.base_offset;
              });
    return out;
}

std::size_t ProducerStateTable::expire(MonoTime now) {
    return std::erase_if(producers_, [&](const auto& kv) {
        return now - kv.second.last_used > limits_.idle_expiry;
    });
}

}  // namespace rivet::broker

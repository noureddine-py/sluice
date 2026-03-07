#pragma once

// rivet::Producer: buffered, batched publishing.
//
// send() places a record in a per-partition batch and returns a future for
// its acknowledgement. A partition's batch is sent when it reaches
// batch_bytes or when its oldest record has waited `linger`, whichever comes
// first; flush() sends everything at once. Batches go out over the
// producer's own connection (it owns a Client).
//
// Partitioning. A record with a key goes to partition_for_key(key, count),
// so equal keys always land in the same partition: the partition count of a
// topic is fixed for its lifetime in this release. A record without a key
// goes to the topic's current "sticky" partition, which moves to the next
// partition each time a batch for it is sealed, spreading unkeyed records
// across partitions one batch at a time. send(topic, partition, record)
// names the partition explicitly.
//
// Ordering. Records sent to one partition are appended in the order send()
// accepted them: batches of a partition are written in order on the one
// connection, and the server appends requests to one partition from one
// connection in arrival order. A batch that fails does not stop later
// batches, so a failure leaves a gap, never a reordering, unless the
// application re-sends the failed records itself.
//
// Buffering and backpressure. The bytes of records accepted and not yet
// acknowledged or failed are bounded by max_buffered_bytes. When a record
// does not fit, send() blocks until acknowledgements free enough space, for
// at most max_block; then its future holds resource_exhausted and the record
// was not accepted (nothing was sent: retrying is safe). With max_block 0,
// send() never blocks on a full buffer. The first send() to a topic also
// looks up its partition count, bounded by max_block.
//
// Failures. A record's future holds its batch's outcome, classified as in
// client.hpp: the server's error, not_sent (never written before
// delivery_timeout, or the producer closed first) or outcome_unknown
// (written, no answer). Without idempotence a batch is never re-sent once
// written.
//
// Idempotent mode (`idempotent = true`, delivery.md section 7). create()
// obtains a producer identity from the server (InitProducer) and every batch
// carries (producer id, epoch, sequence), the sequence counting the batches
// of each partition from 0. The server recognises a batch it has already
// appended and answers it with the original offsets, so a batch whose answer
// was lost with the connection is re-sent automatically, in order, until
// delivery_timeout: a connection reset or a server restart costs no
// duplicate. At most 5 batches per partition are in flight, the size of the
// server's deduplication window. Limits of the guarantee:
//   * a batch that still fails (its delivery_timeout passes, the server
//     refuses it, or the server no longer knows the producer, reported as
//     outcome_unknown) is reported as usual, and the producer obtains a new
//     identity before sending more, because that partition's sequence can no
//     longer be continued safely;
//   * batches of that partition already in flight behind the failed one are
//     then refused by the server as out of sequence (invalid_argument, "not
//     appended"); they were not stored and may be sent again;
//   * deduplication covers this producer's retries only, not records the
//     application sends twice.
//
// Threading. send(), flush() and stats() are thread-safe. close() may be
// called from any thread; send() calls racing with it fail with not_sent.

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <string_view>

#include <rivet/client.hpp>
#include <rivet/error.hpp>
#include <rivet/types.hpp>

namespace rivet {

// The default partitioner: FNV-1a (64-bit; offset basis 0xcbf29ce484222325,
// prime 0x100000001b3) over the key's bytes, modulo `partition_count`.
// Deterministic across processes, platforms and SDK versions; changing it is
// a breaking change. Precondition: partition_count > 0.
[[nodiscard]] std::uint32_t partition_for_key(std::string_view key,
                                              std::uint32_t partition_count) noexcept;

struct ProducerOptions {
    // Bytes (encoded record size) accepted by send() and not yet completed.
    std::size_t max_buffered_bytes = 32U << 20U;
    // A partition's batch is sealed and sent once its encoded size reaches
    // this. A record larger than this travels in a batch of its own.
    std::size_t batch_bytes = 256U << 10U;
    // Longest a record waits for its batch to fill before the batch is sent.
    // 0 sends every record as soon as it is accepted.
    std::chrono::milliseconds linger{5};
    // Longest send() blocks for buffer space or partition metadata.
    std::chrono::milliseconds max_block{60'000};
    // Longest from send() to the outcome. A batch still unsent when it
    // passes fails with not_sent; one written and unanswered with
    // outcome_unknown.
    std::chrono::milliseconds delivery_timeout{120'000};
    // Batches handed to the connection and not yet answered, at most.
    std::size_t max_in_flight_batches = 16;
    // Batch compression. A zstd batch is kept compressed only if that is
    // smaller; batch_bytes and the topic's batch limit apply to the
    // uncompressed size.
    Compression compression = Compression::none;
    int compression_level = 3;  // zstd level, 1 to 19
    // Deduplicated, automatically retried batches (see above). Needs a
    // server that offers InitProducer and permission to publish to some
    // topic.
    bool idempotent = false;
};

// Where an acknowledged record was stored.
struct RecordMetadata {
    std::string topic{};
    std::uint32_t partition = 0;
    std::uint64_t offset = 0;
    AckLevel ack_level = AckLevel::durable;

    friend bool operator==(const RecordMetadata&, const RecordMetadata&) = default;
};

struct ProducerStats {
    std::size_t buffered_bytes = 0;    // accepted and not yet completed
    std::size_t buffered_records = 0;  // likewise, in records
    std::size_t in_flight_batches = 0;
    // The current producer identity of an idempotent producer, else 0.
    std::uint64_t producer_id = 0;
};

class Producer {
  public:
    // Connects as Client::connect() does.
    [[nodiscard]] static Result<Producer> create(const ClientOptions& client,
                                                 const ProducerOptions& options = {});

    Producer(Producer&& other) noexcept;
    Producer& operator=(Producer&& other) noexcept;
    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;
    // close(0): records not yet sent fail with not_sent. Call flush() or
    // close(timeout) first to deliver them.
    ~Producer();

    // Partition chosen by key (or sticky when the record has no key).
    [[nodiscard]] std::future<Result<RecordMetadata>> send(std::string_view topic, Record record);
    [[nodiscard]] std::future<Result<RecordMetadata>> send(std::string_view topic,
                                                           std::uint32_t partition, Record record);

    // Sends every buffered record now and waits until all records accepted
    // before the call have completed (successfully or not; their futures
    // tell). timed_out if some are still outstanding after `timeout`.
    [[nodiscard]] Status flush(std::chrono::milliseconds timeout);

    // Stops accepting records, flushes for up to `timeout`, then fails what
    // remains (not_sent if unsent, outcome_unknown if in flight) and closes
    // the connection. Idempotent.
    void close(std::chrono::milliseconds timeout = std::chrono::milliseconds::zero()) noexcept;

    [[nodiscard]] ProducerStats stats() const;

    class Impl;

  private:
    explicit Producer(std::unique_ptr<Impl> impl) noexcept;

    std::unique_ptr<Impl> impl_;
};

}  // namespace rivet

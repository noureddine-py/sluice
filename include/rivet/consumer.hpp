#pragma once

// rivet::Consumer: a member of a consumer group (consumer-groups.md).
//
// create() connects (the consumer owns a Client) and joins the group. The
// server assigns partitions; a background heartbeat on the consumer's I/O
// thread renews the member's lease every heartbeat_interval, whether or not
// the application is polling. When a heartbeat or commit learns that the
// group has moved to a new generation (rebalance_required) or that the
// member was removed (unknown_member, for example after a server restart),
// the next poll() rejoins before returning anything: it drops every message
// fetched for the old assignment and resumes each newly assigned partition
// from its committed position. Rejoining runs within the client's
// request_timeout, so a poll() that rejoins can take longer than its own
// timeout. Records returned but not committed before a
// rebalance are therefore delivered again (at-least-once; see the
// idempotent-consumer pattern in consumer-groups.md section 7).
//
// Positions. poll() returns messages of each partition in offset order; the
// consumer's position for a partition is one past the last message poll()
// returned. commit() stores those positions: a committed position is the
// next offset to read. A partition without a committed position starts
// according to `reset`: earliest (the log start offset; the default, so a
// new group never skips existing records), latest (the high watermark) or
// none (poll() fails with offset_out_of_range). The same policy applies when
// a fetch finds its position outside the log (retention moved past it).
//
// Commits are explicit and synchronous; nothing is committed automatically.
// A commit can fail with rebalance_required (stale generation; the next
// poll() rejoins), fenced (the partition is not this member's in the current
// generation) or unknown_member; none of these moves any position.
//
// Bounded memory. A partition is fetched only when nothing fetched for it is
// waiting to be returned, so buffered data is at most one fetch response per
// assigned partition (max_partition_fetch_bytes, or one batch if a single
// batch is larger), and at most max_in_flight_fetches fetches are
// outstanding.
//
// Threading. A Consumer is used by one thread at a time: poll(), commit()
// and close() must not run concurrently. Heartbeats and fetch completions
// run on the consumer's I/O thread.

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include <rivet/client.hpp>
#include <rivet/error.hpp>
#include <rivet/types.hpp>

namespace rivet {

enum class OffsetReset : std::uint8_t { earliest, latest, none };

struct ConsumerOptions {
    std::string group{};
    std::vector<std::string> topics{};
    // The member's lease, granted by the server within its configured range
    // (by default 1 s to 5 min).
    std::chrono::milliseconds session_timeout{30'000};
    // How often the background heartbeat runs; must be below the session
    // timeout (a third of it or less is advisable).
    std::chrono::milliseconds heartbeat_interval{3'000};
    OffsetReset reset = OffsetReset::earliest;
    // Byte budget of one fetch for one partition.
    std::uint32_t max_partition_fetch_bytes = 1U << 20U;
    // Longest one fetch waits at the high watermark. Bounded so that, with
    // more partitions than in-flight fetches, every partition is visited.
    std::chrono::milliseconds fetch_max_wait{500};
    std::size_t max_in_flight_fetches = 8;
    // Most messages one poll() returns.
    std::size_t max_poll_messages = 500;
};

class Consumer {
  public:
    // Connects as Client::connect() does, then joins the group.
    [[nodiscard]] static Result<Consumer> create(const ClientOptions& client,
                                                 const ConsumerOptions& options);

    Consumer(Consumer&& other) noexcept;
    Consumer& operator=(Consumer&& other) noexcept;
    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;
    // Calls close().
    ~Consumer();

    // Returns the next messages of the assigned partitions, waiting up to
    // `timeout` for some to arrive; an empty vector if none did. Rejoining
    // the group and looking up positions use the client's request_timeout
    // and may extend the call beyond `timeout`. Fails with the error that
    // stopped it (for example offset_out_of_range under reset policy none,
    // unknown_topic, or the reason a rejoin failed); the consumer stays
    // usable and a later poll() tries again.
    [[nodiscard]] Result<std::vector<Message>> poll(std::chrono::milliseconds timeout);

    // Commits the position of every assigned partition: one past the last
    // message poll() returned, or the starting position if none.
    [[nodiscard]] Status commit(Timeout timeout = {});
    // Commits explicit positions (each the next offset to read).
    [[nodiscard]] Status commit(std::span<const OffsetCommit> offsets, Timeout timeout = {});

    // The current assignment, sorted; empty before the first join completes.
    [[nodiscard]] std::vector<TopicPartition> assignment() const;
    [[nodiscard]] std::uint64_t generation() const;
    [[nodiscard]] std::string member_id() const;
    // The next offset poll() will return for an assigned partition, once
    // known.
    [[nodiscard]] std::optional<std::uint64_t> position(const TopicPartition& partition) const;
    // Moves an assigned partition's position: poll() continues from
    // `offset`, discarding anything already fetched. The way out of
    // offset_out_of_range under reset policy none. invalid_argument if the
    // partition is not assigned. A rebalance replaces the position with the
    // committed one.
    [[nodiscard]] Status seek(const TopicPartition& partition, std::uint64_t offset);

    // Leaves the group (so its partitions move to other members at once),
    // stops heartbeats and closes the connection. Idempotent; reports the
    // LeaveGroup outcome. Uncommitted positions are not committed.
    Status close();

    class Impl;

  private:
    explicit Consumer(std::unique_ptr<Impl> impl) noexcept;

    std::unique_ptr<Impl> impl_;
};

}  // namespace rivet

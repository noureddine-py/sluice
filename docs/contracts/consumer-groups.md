# Consumer groups, leases, generations and committed positions

Status: normative for release 0.1. Builds on `delivery.md` (offsets, at-least-once)
and `metadata.md` (durable positions, incarnation).

## 1. What a group is for

A consumer group lets several processes share the partitions of one or more
topics and record how far they have got. Rivet's coordinator assigns
partitions to members and stores committed positions; it does not deliver
records. Members fetch with ordinary Fetch requests.

Guarantee: **at-least-once**. A record is processed at least once by some
member, provided the group keeps committing. Duplicates occur whenever a
partition moves between members, or a member fails, between processing a
record and committing past it.

## 2. Membership and leases

* A process joins with `JoinGroup(group, topics, session_timeout_ms)`. The
  coordinator assigns a `member_id` (128 random bits, hex encoded) on the
  first join. Rejoining with that id updates the same member.
* `session_timeout_ms` must be in [1 000, 300 000]; default 30 000. It is the
  member's **lease**. Every JoinGroup, Heartbeat and accepted CommitOffsets
  from the member renews it.
* A member whose lease expires is removed. Expiry is checked on every group
  operation and by a sweep that runs at least every 500 ms, so a member is
  removed at most `session_timeout_ms + 500 ms` after its last renewal.
* `LeaveGroup` removes a member immediately.
* Limits: at most 1 000 members per group, 100 topics per subscription and
  10 000 groups with live members. Exceeding one fails with
  `resource_exhausted`.

## 3. Generations and assignment

* The **generation** identifies one membership and assignment of a group. It
  changes exactly when the set of members, the topics any member subscribes
  to, or the partitions of those topics change: a join by a new member, a
  rejoin with a different subscription, a leave, a lease expiry, or a
  subscribed topic being deleted or gaining partitions (`delivery.md` §14).
  A rejoin with an unchanged subscription returns the current generation and
  assignment without starting a new one.
* Generations are `u64` values `(incarnation << 32) | counter`. The counter
  starts at 1 in each server incarnation. Because the incarnation increases at
  every start (`metadata.md`), a generation from before a restart is always
  smaller than any generation issued after it.
* Assignment is computed by the server and is deterministic: for each
  subscribed topic, the members subscribing to it are sorted by `member_id`
  and partitions are dealt round-robin in partition order. Each partition of a
  subscribed topic has exactly one owner in a generation.
* When a member's Heartbeat or CommitOffsets carries an older generation, the
  coordinator answers `rebalance_required` and reports the current
  generation. The member then rejoins to learn its new assignment. A member
  should stop processing partitions it no longer owns.

## 4. Fencing

A CommitOffsets request is accepted only if all of the following hold when it
is processed:

1. `member_id` is a current member of the group (else `unknown_member`);
2. its lease has not expired (else `unknown_member`, and the member is
   removed);
3. the request's generation is the current generation (else
   `rebalance_required` if older, `fenced` if it is not a generation this
   group issued);
4. every partition in the request is assigned to that member in that
   generation (else `fenced`);
5. every committed offset is at most the partition's high watermark at the
   time of the commit (else `offset_out_of_range`).

A rejected commit has no effect on any partition in it. An accepted commit is
durable before it is acknowledged (`metadata.md`).

**Manual positions.** A commit with an empty `member_id` and generation 0 is
accepted only while the group has no members. It lets tools set or reset a
group's positions (for example `rivetctl group reset`) without racing live
consumers.

**What fencing does not do.** Fencing protects the broker's state: a stale
member cannot move a committed position. It cannot stop a stale member from
performing an external side effect it has already started. A member whose
lease expired mid-batch may still write to a database, call a service or
produce to another topic, and the partition's new owner will process the same
records again from the last committed position. Applications whose side
effects must happen once need them to be idempotent (section 7).

## 5. Committed positions

* A committed position is the **next offset to read**. After processing
  offsets 0..9 a member commits 10.
* Valid committed offsets for a partition are `0 <= offset <= HWM`. Committing
  an offset below the log start offset is allowed (the member made progress
  before retention caught up); the next fetch from it gets
  `offset_out_of_range` and the reset policy applies.
* `FetchCommittedOffsets(group, partitions)` returns the stored position, or
  "none" for partitions the group has never committed.
* A member starting a partition uses the committed position if there is one,
  otherwise its reset policy: `earliest` (log start), `latest` (HWM) or `none`
  (fail with `offset_out_of_range`). The SDK default is `earliest`, so a new
  group never silently skips existing records.
* Positions survive restarts; members, leases and generations do not.

## 6. Restart behaviour

After a restart the coordinator has no members. A member that was in the
group before the restart gets `unknown_member` on its next heartbeat or
commit and rejoins as a new member, receiving a generation that is greater
than any it held before. Its uncommitted progress is redone from the
committed positions. No committed position is lost and none moves backwards
because of the restart.

## 7. An idempotent consumer

Make the side effect conditional on a key that identifies the record, and
record that key atomically with the effect. Example with a relational sink:

```sql
CREATE TABLE payments_applied (
    topic     TEXT    NOT NULL,
    partition INTEGER NOT NULL,
    "offset"  BIGINT  NOT NULL,
    PRIMARY KEY (topic, partition, "offset")
);
```

```cpp
for (const rivet::Message& m : batch) {
    db.transaction([&](auto& tx) {
        // Duplicate delivery hits the primary key and the transaction is a
        // no-op, so a fenced member re-running this cannot double-apply.
        if (tx.insert_ignore("payments_applied", m.topic, m.partition, m.offset)) {
            tx.apply_payment(m.value);
        }
    });
}
consumer.commit(next_offset_after(batch));  // may fail with fenced; that is fine
```

The commit can then be lost or rejected without consequence: the worst case is
that records are offered again and the database ignores them. Keying on the
record's own identity (an id inside the payload) works equally well and also
survives re-publication of the same event.

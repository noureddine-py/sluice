# Delivery and durability contract

Status: normative for release 0.1. Code that disagrees with this document is a
defect in one of the two; fix whichever is wrong and keep them in step.

Rivet is a single-node service. Every guarantee below is scoped to one `rivetd`
process owning one data directory on one host. There is no replication, so the
durability of acknowledged data is bounded by the durability of that host's
storage.

## 1. Vocabulary

| Term | Meaning |
| --- | --- |
| Topic | Named stream with a partition count chosen at creation, which can be raised but never lowered (section 14). |
| Partition | Totally ordered, append-only log identified by `(topic, partition index)`. |
| Offset | Unsigned 64-bit position of a record within one partition. Offsets start at 0, increase by exactly 1 per record, and are never reused, even after retention removes the record. |
| Batch | The unit of publication: one or more records published to one partition by one request. |
| Log start offset | Smallest offset still readable in a partition. Retention moves it forward. |
| High watermark (HWM) | One past the last offset that readers may observe. |
| Log end offset | One past the last offset written to the active segment. Equal to the HWM in the absence of in-flight appends. |
| Committed position | The offset a consumer group will read **next** for a partition. |

Rivet uses one offset convention everywhere: **a committed position is the next
offset to read**, never the last processed offset. A consumer that processed
records 0..9 commits 10.

## 2. Ordering

* Records within one partition are delivered in offset order. Offsets reflect
  the order in which the server appended batches to that partition.
* Records within one batch receive consecutive offsets in the order the
  producer listed them.
* There is no ordering relationship between partitions, between topics, or
  between batches sent on different connections. A producer that needs order
  across its own successive batches must wait for each acknowledgement before
  sending the next batch to the same partition, or rely on per-connection
  pipelining described in the wire protocol (requests on one connection to one
  partition are appended in the order received).
* Key-based partitioning is a client concern. The SDK's default partitioner is
  deterministic for a given key and partition count. Adding partitions
  (section 14) changes the count, so records with the same key may go to a
  different partition afterwards. Ordering per key is then kept within each
  partition, but not across the change.

## 3. The states of a publication

A record passes through these states. They are distinct and the server never
reports a later state than it has reached.

1. **Accepted** — the request was framed, authenticated, authorised, and passed
   validation and quota checks. Nothing has been written.
2. **Appended** — the batch was assigned offsets and copied into the
   partition's in-process append queue.
3. **Written** — the batch bytes were handed to the operating system with
   `write(2)`/`pwrite(2)` and every byte was accepted. Survives a crash of the
   `rivetd` process; does **not** survive an operating-system crash or power
   loss.
4. **Durable** — a `fdatasync(2)` covering the batch returned success, together
   with any metadata the batch depends on (a newly created segment file and its
   directory entry are synchronised before the first batch in that segment is
   acknowledged). Survives process crash and OS crash, subject to the storage
   assumptions in section 9.
5. **Visible** — the partition's HWM has advanced past the batch, so fetches
   may return it.

Consumer progress has a separate state:

6. **Committed** — a consumer group's position for the partition was written to
   the metadata journal and the journal was synchronised.

## 4. Acknowledgement levels

Each topic has a `durability` setting, fixed per topic and reported in every
publish acknowledgement so that a client cannot mistake one level for another.

| `durability` | Acknowledged when | Visible when | Loss window |
| --- | --- | --- | --- |
| `fsync` (default) | Durable (state 4) | After durable | None under section 9 assumptions. |
| `os-buffered` | Written (state 3) | After written | Batches acknowledged since the last background sync may be lost on OS crash or power loss. Background sync runs at `os_buffered_sync_interval_ms` (default 1000 ms). |

The publish acknowledgement carries the achieved level (`durable` or
`written`). There is no level weaker than `written`: Rivet never acknowledges a
batch that exists only in process memory.

Records become visible only once they reach the topic's acknowledgement level.
For `fsync` topics this means a consumer can never observe, and therefore never
commit past, a record that a crash could take away.

`fsync` acknowledgements use group commit: appends that arrive while a sync is
in progress are written and then covered by the next single `fdatasync`. Group
commit changes latency and throughput, never the guarantee.

## 5. Batch semantics

* A publish request carries exactly one batch for exactly one partition.
* **A batch is atomic.** All of its records are appended, made durable and made
  visible together, or none are. Readers never observe a prefix of a batch.
  This holds across crashes: recovery either keeps the whole batch (its
  checksum validates) or discards it as part of a torn tail (section 8).
* Limits are checked before any state changes: record count, per-record key and
  header sizes, per-record value size, and total encoded batch size
  (see `docs/reference/configuration.md` for defaults and hard limits). A batch
  that violates any limit is rejected whole with `invalid_argument` or
  `record_too_large` and has no effect.
* Successful acknowledgement returns the batch's base offset and record count;
  record *i* of the batch has offset `base_offset + i`.

## 6. Failure outcomes and retry

The SDK classifies every failed publish into exactly one category.

| Category | Meaning | Safe to retry without duplicates? |
| --- | --- | --- |
| `rejected` | The server answered with an error and made no change (validation, authorisation, quota, unknown topic, partition unavailable before append). | Yes, if the cause is resolved. |
| `not_sent` | The SDK never wrote the request to a connection (no connection, deadline expired while queued, client shut down). | Yes. The SDK retries these automatically within the request deadline. |
| `outcome_unknown` | The request may have reached the server but no response was received (connection reset, deadline expired after the request was written, server restarted). | **No**, unless producer deduplication is enabled (section 7). |

The SDK never automatically retries an `outcome_unknown` publication without
deduplication. Applications that retry such a batch manually must tolerate a
duplicate.

A server-side failure after a batch was appended (for example, a failed
`fdatasync`) is reported as `storage_failure`; the batch's outcome is unknown
from the client's point of view because the data may have reached the disk, so
the SDK reports it as `outcome_unknown` with the server's error attached.

## 7. Producer deduplication (optional)

Deduplication is a bounded best-effort mechanism, not exactly-once delivery.

* A producer opts in by obtaining a producer id from the server. Ids embed
  the server incarnation, so they are unique across restarts without being
  persisted. Each batch then carries `(producer_id, producer_epoch,
  sequence)`, where `sequence` starts at 0 and increases by one per batch per
  partition.
* The server keeps, per partition, the last 5 sequences of each producer and
  the offsets they were assigned. For each incoming batch:
  * the next sequence is appended;
  * a sequence in the window is a duplicate: nothing is appended and the
    original offsets are returned. If the original is written but not yet
    visible, the answer waits for the sync that covers it, so a retry is
    never acknowledged more strongly than the original;
  * a sequence beyond the next one is a gap (`invalid_argument`);
  * a reused sequence with a different record count is `invalid_argument`;
  * an older epoch is `fenced`; a newer epoch must start at sequence 0.
* State is persisted implicitly: the producer fields are stored in each batch
  header, and recovery rebuilds the window from the active segment: from its
  recovery checkpoint (ADR 0007), which records the window's batches inside
  its durable prefix, and from a scan of the batches after it. Producers
  whose last batch lies in an older (sealed) segment are forgotten at
  restart, as are producers idle for an hour or evicted (least recently used)
  when more than 1 000 are tracked per partition.
* A batch for a forgotten producer with a non-zero sequence, or a sequence
  older than the window, is rejected with `unknown_producer`. The SDK reports
  that as `outcome_unknown`, so the application decides.

Implementation: the broker keeps the windows (`broker/producer_state.hpp`);
InitProducer (`wire-protocol.md`) hands out producer ids, requiring publish
permission on at least one topic; the SDK's idempotent producer
(`ProducerOptions::idempotent`) stamps the fields, keeps at most 5 batches
per partition in flight, and re-sends a batch whose outcome is unknown until
its delivery timeout. When a batch fails for good, the batches already in
flight behind it on that partition are reported as `invalid_argument` ("not
appended, safe to send again") rather than re-sent, and the producer takes a
new identity before sending more there.

## 8. Recovery

On startup each partition is recovered before the server reports ready:

* Sealed segments are trusted to be complete; recovery validates their header
  and the first and last batch boundaries implied by the derived index. A full
  checksum scan of sealed data is the job of `rivet-admin verify` and of the
  fetch path, which validates every batch checksum before serving it.
* The active (last) segment is scanned batch by batch, from the start or,
  when it has a valid recovery checkpoint (ADR 0007), from the checkpoint's
  last index entry. The checkpoint records a prefix that was durable when
  it was written; that prefix must be intact, or the partition fails (it is
  never truncated as a torn tail).
* At the first position `P` where a batch cannot be decoded:
  * If the remaining bytes are a **torn tail** — fewer bytes than a batch header,
    a declared length that extends past the end of file, or a checksum failure
    with no valid batch anywhere after `P` — the segment is truncated to `P`,
    the event is logged at `warn` and counted in
    `rivet_storage_recovery_truncated_bytes_total`.
  * If any valid batch exists after `P`, the damage is **mid-log corruption**.
    The partition enters the `failed` state and is not served. Nothing is
    truncated. An operator inspects it with `rivet-admin verify`.
* Derived indexes are rebuilt whenever they disagree with the log.
* Consecutive segments must be contiguous in offsets, except where the later
  segment declares a gap left by an explicit repair (`storage-format.md`,
  "Offset gaps"). A missing segment or overlapping segments fail the
  partition.
* A partition directory holding a `REPAIR` intent file (an interrupted
  `rivet-admin repair --apply`) fails with "an interrupted repair is pending"
  and is left untouched until the repair is finished, so a half-repaired
  partition is never served.

Why a torn tail can be discarded: a batch is acknowledged in `fsync` mode only
after `fdatasync` succeeds, and a successful `fdatasync` covers every byte of
the batch. A crash can therefore tear only batches that were never acknowledged
as durable. The residual risk is media corruption confined to the final
batches of the active segment written since its last recovery checkpoint,
which recovery cannot distinguish from a torn write; it would be truncated.
Damage to checkpointed batches fails the partition instead. For `os-buffered` topics, recovery may also
truncate batches that were acknowledged at the `written` level, which is the
documented loss window.

## 9. Storage assumptions

The durability claims above hold only if all of the following are true:

* The data directory is on a local Linux filesystem (ext4 or XFS are the tested
  targets) that honours `fdatasync(2)` and `fsync(2)` on directories.
* The storage device honours cache flushes or has power-loss protection.
* Nothing other than `rivetd` and `rivet-admin` modifies the data directory.
* A failed `fdatasync` is treated as permanent for that file. Linux may drop
  dirty pages after reporting a write-back error, so retrying the sync can
  falsely succeed. Rivet never retries; see section 10.

The automated tests exercise process termination (`SIGKILL`) and injected I/O
failures. They do not, and cannot, prove behaviour under power loss.

## 10. Unavailable partitions

A partition enters the `failed` state, rejects publishes and fetches with
`partition_unavailable`, and makes the server report not ready, when:

* `fdatasync` or `write` fails on its active segment after a batch was written
  (pending acknowledgements in that sync group fail with `storage_failure`);
* `ENOSPC` occurs after some bytes of a batch reached the file (a write that
  fails before any byte is accepted fails only that batch with `no_space` and the
  partition stays available);
* recovery finds mid-log corruption;
* segment rotation fails after the old segment was sealed.

The state is cleared only by restarting the server, which re-runs recovery.
The metadata journal follows the same rule: a failed journal sync makes the
whole server reject metadata mutations (topic changes, offset commits) and
report not ready.

## 11. Fetching

* A fetch names a partition, a start offset and a byte budget. It returns whole
  batches beginning with the batch that contains the start offset; the client
  discards records before the start offset in that first batch.
* A fetch never returns data at or beyond the HWM.
* A start offset inside a repair gap (offsets removed by `rivet-admin repair`)
  is served from the first offset after the gap, so the first returned record
  has a larger offset than requested. Offsets therefore always increase but
  are not guaranteed to be consecutive after a repair; a consumer that must
  notice lost records compares consecutive offsets.
* `start offset == HWM`: the response is empty, after waiting up to the
  request's `max_wait_ms` for new data.
* `start offset < log start offset` or `start offset > HWM`: the fetch fails with
  `offset_out_of_range` and reports the current log start offset and HWM. The
  SDK applies the consumer's configured reset policy (`earliest`, `latest` or
  `none`); `none` surfaces the error.
* The server verifies every batch checksum before sending it. A mismatch fails
  the fetch with `corrupt_data`, marks the partition `failed`, and is counted.
* A response always contains at least one whole batch if one is available at the
  start offset, even if that batch exceeds the request's byte budget, so a
  consumer can never be stuck behind a batch larger than its budget. Every
  response still fits the payload limit the client advertised in Hello
  (`wire-protocol.md` section 5). If the first batch alone cannot fit that
  limit, the fetch fails with `record_too_large`, naming the batch size; the
  client must raise its receive limit. Topic `max_batch_bytes` defaults (4 MiB)
  sit well below the SDK's default receive limit (16 MiB), so this arises only
  from deliberate misconfiguration.
* Otherwise the byte budget is respected exactly: batches are added while the
  total stays within it.

## 12. Consumer groups

See `docs/contracts/consumer-groups.md` for the full model. Summary:

* Membership is lease-based. A member must heartbeat within `session_timeout_ms`
  or it is removed.
* Each membership change produces a new **generation**. Assignments are
  computed by the server and tied to a generation.
* Commits must name the member id and the current generation, and the member
  must own the partition in that generation. Otherwise the commit is rejected
  with `fenced` and has no effect.
* A committed position must satisfy `offset <= HWM` at the time of the commit.
* Generations are monotonic across restarts: they embed a server incarnation
  number that is persisted and incremented at every start. Member ids and
  leases do not survive a restart; members must rejoin. Committed positions do
  survive.
* Fencing protects the broker's state. It cannot stop a member whose lease
  expired from performing an external side effect it had already started. The
  consumer-group contract shows an idempotent consumer pattern for that case.

## 13. Retention

* Retention operates on whole sealed segments. The active segment is never
  deleted.
* A segment is eligible when all its records are older than `retention_ms` or
  when deleting it keeps the partition at or above `retention_bytes`.
* Removing a segment first advances the log start offset (so new fetches below
  it fail with `offset_out_of_range`), then unlinks the files. A fetch that
  already resolved its segment keeps reading through its open descriptor; it is
  never served partial data from a deleted file.
* Retention never removes data above a committed group position merely because
  a group is behind. Consumer lag is surfaced in metrics, not enforced.

## 14. Topic lifecycle

* Topic names match `[A-Za-z0-9._-]{1,200}` and are not `.` or `..`. Names are
  never used as path components; partition directories are keyed by a numeric
  topic id that is never reused.
* Creation becomes visible atomically when the creation record is synced to the
  metadata journal. Directories left behind by an interrupted creation are
  removed at startup.
* Deletion is two-phase. The `deleting` record is journaled first: from then on
  new publishes, fetches and commits for the topic fail with `topic_deleted`,
  and in-flight requests either complete before the partition closes or fail
  with `topic_deleted`. The files are then removed and a `deleted` record is
  journaled. A restart in between resumes the deletion.
* A topic with the same name cannot be created until deletion completes
  (`topic_being_deleted`). A recreated topic gets a new id; committed group
  positions for the old topic are discarded with it.
* **Adding partitions.** A topic's partition count can be raised, up to
  1024, but never lowered; lowering would discard records.
  * The new partitions' directories are created and synced first. The
    growth is then journaled (`topic_partitions_added`), and the partitions
    are opened and take requests before the call returns. A crash before the
    journal entry leaves empty directories, which startup removes. After it,
    the partitions are opened like any other at the next start.
  * Existing partitions, their offsets and their committed positions are
    untouched. New partitions start at offset 0.
  * Every group subscribed to the topic starts a new generation (see
    `consumer-groups.md` §3), and its members are assigned the new
    partitions when they rejoin. A new partition has no committed position,
    so a consumer starts it by its reset policy. Use `earliest` so that
    records published to it before the group's first fetch are not skipped.
  * Producers send to the new partitions only once they know the new count.
    Keyed records move as described in section 2.

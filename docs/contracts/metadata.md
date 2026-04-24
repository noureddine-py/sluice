# Control metadata: data directory, metadata log and snapshot

Status: normative. Companion to `delivery.md` (guarantees) and
`storage-format.md` (byte layouts of batches and segments).

## Data directory

```
<data-dir>/
  FORMAT                     marker: layout version (text, written once)
  LOCK                       flock(2) target; holds the owning pid for diagnostics
  meta/
    log/                     the metadata log: a partition log (storage-format.md)
    snapshot                 latest catalog snapshot (atomic replace)
  topics/<topic-id>/<p>/     partition logs, one directory per partition
  trash/<topic-id>/          topics whose files are being removed
```

* `FORMAT` contains `rivet-data-directory 1\n`. A directory without it is
  initialised only when the caller explicitly asks to create one; a
  different version is refused with `unsupported_format` before anything else
  is read.
* `LOCK` is taken with a non-blocking exclusive `flock` before any other file
  is opened and held for the life of the process. A second `rivetd` or a
  writing `rivet-admin` on the same directory fails with `unavailable` and the
  holder's pid. `flock` is advisory and per open file description; it is not
  reliable on network filesystems, which are unsupported (`delivery.md` §9).

## One authoritative scheme

All control metadata lives in one place: the **metadata log** plus the
**snapshot** that compacts it. There is no other durable store for topics,
group positions or the server incarnation. Partition data directories are
derived from the catalog: a directory that the catalog does not know is an
orphan and is removed at startup.

The metadata log reuses the partition-log implementation. Each metadata
change is one record whose value is an encoded entry; one change is one batch,
so a change is atomic, checksummed, and subject to the same torn-tail and
corruption policy as topic data. Metadata appends always use `fsync`
durability.

### Entry encoding

Every record value is `u16 type` followed by the type's fields
(little-endian, strings as u16 length + bytes):

| Type | Name | Fields |
| ---: | --- | --- |
| 1 | `server_started` | `u64 incarnation` |
| 2 | `topic_created` | `u64 topic_id`, `string name`, `u32 partitions`, topic config, `i64 created_ms` |
| 3 | `topic_config_updated` | `u64 topic_id`, topic config |
| 4 | `topic_deleting` | `u64 topic_id` |
| 5 | `topic_deleted` | `u64 topic_id` |
| 6 | `offsets_committed` | `string group`, `i64 commit_time_ms`, `u32 n`, n × (`u64 topic_id`, `u32 partition`, `u64 offset`, `u64 generation`, `string metadata`) |
| 7 | `topic_partitions_added` | `u64 topic_id`, `u32 partitions` (the new count) |

Topic config is `u8 durability`, `i64 retention_ms` (−1 = unlimited),
`i64 retention_bytes` (−1 = unlimited), `u64 segment_bytes`, `i64 segment_ms`,
`u32 max_batch_bytes`.

An entry type this build does not know makes startup fail with
`unsupported_format`: it was written by a newer server and skipping it could
lose state. An entry that is well-formed but inconsistent with the state
built so far (for example, deleting a topic that was never marked deleting)
makes startup fail with `corrupt_data`.

Only `durability` and `segment_bytes` are immutable after creation; the
other config fields may be changed with `topic_config_updated`. The partition
count only grows: `topic_partitions_added` must name an active topic and a
count above its current one and at most 1024, or it is `corrupt_data`. The
snapshot stores each topic's current count, so it needs no change for it.

### Snapshot

`meta/snapshot` is written with the temp-file, sync, rename, directory-sync
sequence, so it is always either the previous or the new snapshot.

| Field | Notes |
| --- | --- |
| `u32 magic` = `0x4E535652` ("RVSN") | |
| `u16 version` = 1, `u16 flags` = 0 | |
| `u64 applied_offset` | Metadata-log offset of the first entry *not* reflected |
| `u32 payload_length`, `u32 payload_crc` | CRC-32C of the payload |
| payload | `u64 next_topic_id`, `u64 incarnation`, topics (id, name, partitions, config, state), committed positions (group, topic id, partition, offset, generation, metadata, commit time) |

After a snapshot is written at `applied_offset = S`, metadata-log segments
whose records all lie below `S` may be removed. Removal happens only after the
snapshot rename and directory sync have succeeded.

### Recovery

1. Take `LOCK`, check `FORMAT`.
2. Load `snapshot` if present and valid; otherwise start from the empty state
   with `S = 0`. A snapshot that exists but fails validation is fatal: it
   cannot be skipped safely because the log before `S` may already be gone.
3. Open the metadata log. If it is failed (corruption) or its log start
   offset is greater than `S`, startup fails.
4. Replay every entry from `S` to the high watermark.
5. Append `server_started` with `incarnation + 1` and sync it.
6. Resume interrupted deletions (`deleting` topics), empty `trash/`, and
   remove topic directories unknown to the catalog.

## Topic lifecycle persistence points

Creation:

1. Validate the name and config; reject if the name exists
   (`already_exists`) or is being deleted (`topic_being_deleted`).
2. Choose `topic_id = next_topic_id`.
3. Create `topics/<id>/` and one directory per partition; sync the parents.
4. Append `topic_created`; sync. The topic now exists.

A crash before step 4 leaves directories with an unjournaled id; step 6 of
recovery removes them. A crash after step 4 leaves a known topic whose
partitions may lack segments; opening a partition with no segments creates
segment 0.

Deletion:

1. Append `topic_deleting`; sync. New operations on the topic fail with
   `topic_deleted`; the broker closes the partitions, failing requests that
   are still queued.
2. Rename `topics/<id>` to `trash/<id>`, sync both parents, remove the tree.
3. Append `topic_deleted`; sync. Committed positions for the topic are
   dropped with it.

A crash at any point is resumed by recovery: `deleting` topics continue from
step 2, and anything in `trash/` is removed.

## Committed positions

A committed position is the next offset to read (`delivery.md` §1). The
catalog stores, per `(group, topic id, partition)`, the offset, the group
generation that committed it, optional application metadata (at most 1 KiB),
and the commit time. Validation of the generation, membership and offset
range happens in the group coordinator before the catalog is asked to persist
the commit; the catalog persists exactly what it is given, atomically for all
partitions in one request.

The incarnation, incremented and journaled at every start, is the high half of
every group generation (`consumer-groups.md`), which keeps generations
monotonic across restarts without journaling every rebalance.

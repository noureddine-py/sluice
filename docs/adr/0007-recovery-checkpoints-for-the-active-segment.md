# ADR 0007: Recovery checkpoints bound the scan of the active segment

Status: accepted (2026-11-15)

## Context

Startup recovers each sealed segment from its index: it validates the
header and scans from the last index entry, at most one index interval
(4 KiB by default). The active segment has no index on disk, so startup
scanned it from the first batch, checksum-verifying every byte: up to
`segment_bytes` (64 MiB by default) per partition after every restart,
clean or not. The specification asks for bounded startup recovery work
where practical.

The scan has two jobs besides finding the end of the log: it rebuilds the
in-memory index, and it collects the producer batches from which
deduplication state is rebuilt (delivery contract §7). A shortcut has to
reproduce both. It also decides what is a torn tail: damage at the end of
the active segment with nothing valid after it is truncated, which is
right for a write the crash interrupted, but would equally truncate
acknowledged records damaged in place (the residual risk recorded in §8).

## Decision

1. **A checkpoint file per active segment.** `<base>.ckp` records a prefix
   of the active segment known to be durable (`durable_size`, a batch
   boundary, and the offset after it), the segment's index entries below
   it, and the producer batches below it that the deduplication window
   holds. It is written atomically (temporary file, `fsync`, rename,
   directory `fsync`), checksummed, and validated on load beyond its
   checksum.
2. **Durable means synced.** A partition tracks the durable extent of its
   active segment: what the last successful sync covered, the header of a
   newly rolled segment, or, after recovery, the whole segment in `fsync`
   mode (recovery syncs it) and the checkpointed prefix in `os-buffered`
   mode. A checkpoint never claims more.
3. **Startup with a valid checkpoint** resumes the index from the
   checkpoint, scans the durable prefix from its last index entry (at most
   one index interval), which must end exactly at `durable_size` with the
   recorded offset, and then scans the tail as before, applying the
   torn-tail rule only there. Producer state is the checkpoint's batches
   followed by the tail's.
4. **Damage inside the durable prefix fails the partition.** Those bytes
   were synced before the checkpoint was written, so damage there is not a
   torn write; recovery does not truncate it (an operator can repair the
   partition, ADR 0006). A segment shorter than its durable prefix also
   fails.
5. **Checkpoints are disposable.** A missing checkpoint, one that fails its
   checks, or one for a segment that is no longer active is removed and
   recovery scans in full. Rolling removes the old segment's checkpoint.
   Backups never copy checkpoints; repair removes those of the segments it
   rewrites.
6. **When to write.** The partition worker writes one when the durable
   extent has grown by `storage.recovery_checkpoint_bytes` (8 MiB by
   default) since the last one, checked at each maintenance pass, and when
   the partition closes cleanly. 0 disables checkpoints.

## Consequences

* After a clean shutdown, startup scans at most one index interval of each
  active segment instead of all of it; after a crash, one index interval
  plus whatever was appended since the last checkpoint.
* Within the checkpointed prefix, startup no longer verifies every batch
  checksum before index entry `n - 1`. This is the policy already applied
  to sealed segments: the fetch path verifies every batch it serves (and
  fails the partition on a mismatch), and `rivet-admin verify` checks
  everything.
* Media damage to acknowledged records at the end of the active segment is
  now detected rather than truncated, when a checkpoint covers them. The
  residual risk in delivery contract §8 shrinks to the records written
  since the last checkpoint.
* A checkpoint write costs two `fsync`s per partition per 8 MiB appended.

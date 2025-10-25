# ADR 0001: The metadata log reuses the partition log

Status: accepted (2026-11-15)

## Context

The catalog needs a durable, ordered, crash-safe journal of metadata changes
(topic lifecycle, committed positions, incarnations). The partition log
already provides exactly that for topic data: checksummed atomic batches,
contiguous offsets, segment rolling, torn-tail truncation versus mid-log
corruption, offset-based removal of old segments, and a fault-injection test
suite.

## Decision

Store each metadata change as a single-record batch in a `PartitionLog`
under `meta/log/`, always with `fsync` durability, and compact it with an
atomically replaced snapshot that records the first offset it does not
cover. Segments wholly below that offset are removed after the snapshot is
durable.

## Consequences

* One implementation of the recovery policy, tested once, applies to both
  data and metadata. A second journal format would have duplicated it.
* The metadata log inherits the 64 MiB batch cap, which bounds the largest
  single change (a commit of 10 000 partitions is well below it).
* Snapshot compaction needed one small storage feature,
  `RetentionPolicy::remove_before_offset`.
* Metadata appends pay the same group-commit path as data appends once the
  catalog runs on the partition worker; today each mutation syncs on its
  own, which is acceptable at metadata rates and is noted as a possible
  optimisation.

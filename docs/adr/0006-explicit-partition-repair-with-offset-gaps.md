# ADR 0006: Explicit partition repair that leaves declared offset gaps

Status: accepted (2026-11-15)

## Context

Recovery never discards data in the middle of a log on its own (delivery
contract §8): mid-log corruption, a damaged sealed segment or a missing
segment file fails the partition until an operator acts. Before this record
the only actions were restoring a backup or salvaging records with
`rivet-admin export` into a new topic, which renumbers every offset and
loses the consumer positions of the old topic.

Operators need a third option for a partition whose damage is confined to
part of its log: give up exactly the damaged records, keep everything else
with its original offsets, and make the partition available again. The
specification requires such a repair to explain its changes and to run only
in an explicit destructive mode.

Constraints:

* Offsets must never be reused. A consumer may already have read, or
  committed a position past, an offset in the damaged range; handing the same
  offset to a different record later would silently corrupt its view.
* Offsets are contiguous within a segment (storage format, "Segment file"),
  so a hole in the offset space can exist only between segments.
* An interruption at any point of the repair (crash, `ENOSPC`, failed sync)
  must leave a directory that is either repaired or can be repaired by
  running the command again, and that `rivetd` never serves half-repaired.
* The removed bytes are evidence of a storage fault; they must be kept for
  analysis, preferably off the suspect device.

## Decision

1. **Gaps are declared in the segment header.** Bit 0 of the segment
   header's `flags` field (`follows_gap`) states that the segment's base
   offset is greater than the end of the segment before it, and that the
   offsets in between were removed by a repair. Recovery accepts a
   discontinuity between two segments only when the later one carries the
   flag; any other discontinuity is still corruption. The declaration lives
   with the data it describes, so there is no second store to order against
   the segment files, and retention needs no new bookkeeping (a gap
   disappears with the segment before it).
2. **Repair splits segments around damage.** For each damaged region the
   valid batches before it stay in the original segment, which is truncated
   at the damage; each later run of valid batches is copied into a new
   segment file named by its base offset. The damaged bytes are copied out
   before anything is changed. A header that is damaged while the batches
   behind it are intact is rewritten instead.
3. **Fetches skip gaps.** A fetch whose start offset lies in a gap is served
   from the first segment after it. The response's first record then has a
   larger offset than requested, which the SDK already accepts (it only
   requires increasing offsets). Gaps are never at or past the high
   watermark, and offsets before the log start offset still fail with
   `offset_out_of_range`; a damaged region at the very start of the log moves
   the log start offset forward instead of leaving a gap.
4. **Plan, then apply.** `rivet-admin repair DATA_DIR` reads the directory
   under the shared lock and prints the plan: each partition, each damaged
   range, the offsets that would be removed and the files that would change.
   It changes nothing. `rivet-admin repair --apply --quarantine DIR DATA_DIR`
   takes the exclusive lock (so `rivetd` must be stopped), recomputes the
   plan, and carries it out. `DIR` receives the removed bytes and must not
   be inside the data directory.
5. **An intent file makes the repair restartable.** Before changing a
   partition, the repair writes `REPAIR` (atomically, checksummed) into the
   partition directory, listing every step. Every step is idempotent. The
   file is removed only after the last step is durable. While it exists,
   recovery fails the partition ("an interrupted repair is pending"), so a
   half-repaired partition is never served; running the command again
   finishes the recorded steps rather than planning anew.
6. **Scope.** Repair handles partition logs: mid-log corruption in active or
   sealed segments, damaged segment headers, and missing segment files. It
   does not repair the catalog (restore a backup instead), and it leaves what
   startup already repairs (torn tails, derived indexes, leftovers) to
   startup.

## Consequences

* A repaired partition keeps its topic, offsets and committed consumer
  positions. Exactly the records in the damaged byte ranges are lost; the
  plan names their offsets before anything happens.
* The segment header `flags` field gains its first defined bit. Format
  version 1 has not been released without it, so the version does not
  change; a reader that predates the bit would refuse a repaired partition
  as corrupt rather than misread it.
* Consumers see offsets jump across a gap, as they would after retention. A
  consumer that needs to notice lost records can compare consecutive
  offsets; the operator learns of the loss from the plan, the recovery log
  and `rivet-admin verify`, which reports every declared gap.
* Producer deduplication state is rebuilt from the active segment only (as
  after any restart); a repair that makes an older segment active can shorten
  the deduplication window for batches written before the repair.
* Repair is an offline operation. It requires the operator to stop the
  server, which is acceptable for an action that already means data loss.

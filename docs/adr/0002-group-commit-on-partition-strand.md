# ADR 0002: Group commit on a per-partition strand

Status: accepted (2026-11-15)

## Context

The default acknowledgement level requires `fdatasync` before a publish is
acknowledged. One sync per batch caps throughput at the device's sync rate.
The partition log is single-writer by design, and syncs must never run on a
network thread.

## Decision

Each partition has an Asio strand on the broker's blocking pool. Appends run
on the strand and write immediately; an `fsync` append then waits for the
next *sync epoch*. The first append after a sync posts one sync task to the
back of the strand's queue, so every append already queued is written before
the sync runs and is covered by it. Completion is signalled through a timer on
the same strand, so no group-commit state is shared across threads.

## Alternatives considered

* A dedicated sync thread overlapping writes with the previous sync: more
  throughput under load, but cross-thread state and an extra ordering proof.
  Deferred until benchmarks show the strand serialising writes behind syncs
  is the bottleneck.
* Timed batching (wait N ms for more appends): adds latency at low load for
  no benefit; the queue-driven approach batches exactly when there is
  concurrency.

## Consequences

* Concurrent publishers share syncs automatically (tested: 200 concurrent
  appends need fewer than 200 syncs).
* A failed sync fails every waiter in its epoch and the partition; nothing is
  acknowledged after a failed durability barrier.
* While a sync runs, the strand holds its partition's appends; other
  partitions proceed on other pool threads.

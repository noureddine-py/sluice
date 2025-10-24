# Architecture overview

Rivet is one process (`rivetd`) owning one data directory, plus a client
library and tools. This document describes the module boundaries, which
executor owns each piece of state, and how a request travels through the
system. The guarantees themselves are in `docs/contracts/`.

## Modules

Dependencies point downwards only; each module is a static library.

```
apps/rivetd ── server ── broker ──┬── catalog ── storage ── record ── io ── base
                 │                ├── consumer ───────────────────────────┘
                 │                └── observability
                 └── protocol ──────────────────────────── base
librivet (client) ── protocol, record, base
```

| Module | Owns | Does not know about |
| --- | --- | --- |
| `base` | Error model, byte codec, CRC-32C, clocks, checked arithmetic | Everything else |
| `io` | The filesystem seam: positioned I/O, sync, rename, locking | Formats |
| `record` | Record batch format: encode, staged validation, iteration | Files, sockets |
| `storage` | Segments, indexes, partition logs, recovery, retention | Topics, names, networking |
| `catalog` | Data directory, metadata log + snapshot, topics, committed positions | Partition contents, groups' membership |
| `consumer` | Group membership, leases, generations, assignment, fencing | Persistence (delegated to a callback) |
| `broker` | Composition: partition workers, topic registry, long polling, health, metrics | Wire format, sockets |
| `protocol` | Frames, Hello, message bodies, compatibility rules | Storage and catalog types |
| `server` | Sockets, sessions, dispatch, limits, shutdown | Storage internals |
| `observability` | Logging, metrics registry, HTTP operational endpoint | Domain logic |
| `config` | Daemon settings schema and parser | Runtime components |

Two rules keep the boundaries useful. The protocol library depends only on
`base`, because the client SDK links it; mapping between wire and domain types
happens in the server. And storage never sees topic names: partition
directories are keyed by catalog-assigned numeric ids.

## Execution model and ownership

| State | Owner | Notes |
| --- | --- | --- |
| Sockets, sessions, frame decoding | Server I/O threads (`asio::io_context`, N threads); each session serialises its own work | Never blocks on disk |
| Partition writer state (`PartitionLog` appends, syncs, rolls, retention) | The partition's strand on the broker's blocking pool | Single-writer rule of `PartitionLog` |
| Partition reads | Any pool thread | Reads pin segments with `shared_ptr` |
| Group-commit bookkeeping (`sync_signal_`, epochs) | The partition's strand | Never touched elsewhere |
| Catalog state | `Catalog` mutexes (`write_mu_` → `state_mu_`) | Mutations run on the pool because they fsync |
| Group membership | `GroupCoordinator` map mutex → per-group mutex | A commit holds its group mutex across the durable write |
| Topic registry | `Broker::topics_mu_` (shared) | Never held across a suspension or blocking call |
| Long-poll waiters | `DataNotifier` mutex; each waiter's timer on its own executor | Wake-ups are posted to the timer's executor |
| Metrics instruments | Relaxed atomics | Registry mutex only for creation and rendering |

Blocking work never runs on a network thread: the broker moves every
operation that can touch the disk (catalog mutations, reads, validation of
large batches, commits) onto its pool with `co_spawn`, and the awaiting
coroutine resumes on its original executor.

There are no detached threads. Background loops (partition maintenance, the
group-session sweep, the HTTP endpoint's accept loop) are coroutines whose
timers are cancelled by `close()`/`shutdown()`/`stop()`; the thread pool and
I/O threads are joined during shutdown.

## A publish, end to end

1. The session decodes a frame (bounded by the limit advertised in Hello),
   decodes the Publish body and copies the batch into an owned buffer.
2. The broker resolves the topic and partition, then validates the batch on
   the pool: checksum, structure and the topic's limits.
3. `PartitionWorker::submit_append` admits it against the partition's pending
   limits (or answers `resource_exhausted`) and spawns the append on the
   partition strand.
4. On the strand the log assigns offsets, rolls the segment if needed and
   writes the batch. For an `fsync` topic the append waits for the next sync
   epoch; the first waiter posts one `fdatasync` behind everything already
   queued, so concurrent appends share it.
5. The sync completes; the high watermark advances; waiting fetches are
   notified; each append's coroutine resumes and the acknowledgement travels
   back to the session, which writes the response.

A failed sync answers every waiter of that epoch with `storage_failure` and
moves the partition to the failed state; nothing written in that epoch
becomes visible.

## Recovery, end to end

`Broker::open` takes the data-directory lock, checks the format marker,
recovers the catalog (snapshot + metadata-log replay, new incarnation,
resumed deletions, orphan cleanup), then opens every partition in parallel.
Each partition validates sealed segments cheaply (header, stored index,
tail chain) and scans the active one fully, truncating a torn tail or
failing on mid-log corruption. A failed partition is reported and served as
unavailable; it does not stop the server from starting.

## Where to look next

* `docs/contracts/delivery.md` — what an acknowledgement means.
* `docs/contracts/storage-format.md`, `metadata.md` — on-disk formats.
* `docs/contracts/wire-protocol.md` — the network protocol.
* `docs/contracts/consumer-groups.md` — leases, generations and fencing.
* `docs/adr/` — why the consequential choices were made.

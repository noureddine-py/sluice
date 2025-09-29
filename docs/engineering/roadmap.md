# Roadmap

Milestones from the assignment brief, with the state of each. "Done" means
implemented, tested and on `main`; it does not mean finished forever.

| # | Milestone | State |
| --- | --- | --- |
| 0 | Foundation: contracts, presets, CI, first tests, audit rules | Done |
| 1 | Core primitives: error model, byte codec, CRC-32C, clocks, filesystem seam | Done |
| 2 | Storage records: batch format, staged validation, builder | Done |
| 3 | Segments and recovery: rotation, indexes, torn-tail policy, injected failures | Done (fault campaigns in progress) |
| 4 | Durable metadata: catalog, metadata log + snapshot, topic lifecycle | Done |
| 5 | Network skeleton: frames, Hello, sessions, bounded dispatch | Frames and Hello done; bodies and sessions in progress |
| 6 | Publish path: client to disk, acknowledgement levels, group commit | Next |
| 7 | Fetch path: bounded reads, long polling, ordering tests | Next |
| 8 | Consumer groups: leases, generations, fencing, durable positions | Coordinator done; wiring pending |
| 9 | Security and limits: authentication, authorisation, TLS, quotas | Pending |
| 10 | Retention and lifecycle: scheduler, safe deletion, orderly shutdown | Storage primitives done; scheduling pending |
| 11 | Operational tools: verify, export, backup, restore | Pending |
| 12 | SDK and packaging: installed library, external consumer, CLI | Pending |
| 13 | Reliability campaigns: fault injection, fuzzing, sanitizers, stress | In progress |
| 14 | Performance: baselines, profiling, justified optimisations | Pending |
| 15 | Release audit | Pending |

## Extensions, considered after the core is correct

* Producer deduplication (`delivery.md` section 7): specified; the batch
  header already carries producer id, epoch and sequence. Not implemented.
* Timestamp-based seeking: storage support exists
  (`PartitionLog::offset_for_timestamp`); exposed through ListOffsets.
* Compressed batches: the batch attribute bits are reserved; decoders reject
  any codec other than `none` with `unsupported`.

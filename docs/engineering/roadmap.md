# Roadmap

Milestones from the assignment brief, with the state of each. "Done" means
implemented, tested and on `main`; it does not mean finished forever.

| # | Milestone | State |
| --- | --- | --- |
| 0 | Foundation: contracts, presets, CI, first tests, audit rules | Done |
| 1 | Core primitives: error model, byte codec, CRC-32C, clocks, filesystem seam | Done |
| 2 | Storage records: batch format, staged validation, builder | Done |
| 3 | Segments and recovery: rotation, indexes, torn-tail policy, injected failures | Done, including recovery checkpoints for the active segment (ADR 0007) |
| 4 | Durable metadata: catalog, metadata log + snapshot, topic lifecycle | Done |
| 5 | Network skeleton: frames, Hello, sessions, bounded dispatch | Done |
| 6 | Publish path: client to disk, acknowledgement levels, group commit | Done |
| 7 | Fetch path: bounded reads, long polling, ordering tests | Done |
| 8 | Consumer groups: leases, generations, fencing, durable positions | Done |
| 9 | Security and limits: authentication, authorisation, TLS, quotas | Done: tokens, ACLs, TLS in server and SDK, per-principal quotas |
| 10 | Retention and lifecycle: scheduler, safe deletion, orderly shutdown | Done |
| 11 | Operational tools: verify, export, backup, restore | Done offline, plus `repair` (ADR 0006). Online backup of a running server: captured by the broker; not exposed over the network yet |
| 12 | SDK and packaging: installed library, external consumer, CLI | Done: installed SDK, external `find_package` project, `rivetctl` |
| 13 | Reliability campaigns: fault injection, fuzzing, sanitizers, stress | Done: crash and fault campaigns, fuzz targets (CI smoke, nightly), ASan and TSan in CI. The nightly ASan soak has not been observed running on GitHub yet |
| 14 | Performance: baselines, profiling, justified optimisations | Baselines measured with `rivet-bench` (`docs/benchmarks/results.md`). Earlier optimisations were justified by measurement: hardware CRC-32C and catalog group commit. No profiling-led pass yet |
| 15 | Release audit | Pending |

## Extensions, considered after the core is correct

The brief lists these as the adjacent extensions to consider.

* **Producer deduplication** (`delivery.md` section 7): done. It is bounded,
  and the SDK's idempotent producer uses it.
* **Timestamp-based seeking:** done. ListOffsets resolves a timestamp from
  the segment index, and the SDK and `rivetctl` expose it (`time:T`
  positions).
* **Compressed batches:** done. Producers compress with zstd, and the server
  validates the result by decompressing it once.
* **Per-topic quotas:** not started. Quotas are per principal today.
* **Compatibility tooling:** formats are versioned and checked, and unknown
  versions are refused (`docs/operations/compatibility.md`). There is no
  upgrade tool, since there is only one version of each format.
* **Richer operational diagnostics:** `rivet-admin verify` and `repair`,
  `/readyz` reasons, metrics and `rivetctl topic|group describe` exist. An
  offline inspector for segment, index, checkpoint and metadata files does
  not.

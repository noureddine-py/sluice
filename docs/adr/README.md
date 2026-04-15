# Architectural decision records

| ADR | Decision |
| --- | --- |
| [0001](0001-metadata-log-reuses-partition-log.md) | The metadata log reuses the partition log |
| [0002](0002-group-commit-on-partition-strand.md) | Group commit on a per-partition strand |
| [0003](0003-asio-coroutines-execution-model.md) | Asio with C++20 coroutines as the execution model |
| [0004](0004-server-side-assignment-eager-generations.md) | Server-side assignment with eager generations |
| [0005](0005-strict-config-format.md) | A small strict configuration format with a single schema |
| [0006](0006-explicit-partition-repair-with-offset-gaps.md) | Explicit partition repair that leaves declared offset gaps |
| [0007](0007-recovery-checkpoints-for-the-active-segment.md) | Recovery checkpoints bound the scan of the active segment |
| [0008](0008-quota-policy-per-topic-and-per-principal.md) | Per-topic and per-principal quotas from an operator policy file |

The custom framed wire protocol is justified in `docs/contracts/wire-protocol.md`
section 1 rather than in a separate record.

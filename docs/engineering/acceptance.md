# Acceptance scenarios

The twenty scenarios the project must demonstrate (assignment spec, section
17), each mapped to the automated tests or commands that show it, with its
status. *Passing* means the named tests exist and pass in CI; *partial* means
the behaviour is shown but not in the scenario's full form, as noted;
*pending* means it is not demonstrated yet.

`SystemTest.*` and `SecurityTest.*` (`tests/system/`, CTest label `system`)
run the built `rivetd` and `rivet-admin` binaries as child processes on
temporary data directories and free ports, learn the ports from rivetd's
`--ready-file`, and drive them over TCP through the client SDK
(`include/rivet/`), as an application would. `SdkPackage.*` (label
`package`) builds a separate CMake project against the installed SDK. Other
names are in-process tests against the real components.

| # | Scenario | Demonstrated by | Status |
| ---: | --- | --- | --- |
| 1 | A clean checkout builds with the documented toolchain | CI jobs `gcc`, `clang`, `release`, `asan`, `tsan` on GitHub, each configuring from a fresh checkout with the commands in `docs/development/building.md` | passing |
| 2 | The server starts with a temporary data directory and validated configuration | `SystemTest.StartsFromAValidatedConfigAndServesAMultiPartitionTopic` (`rivetd --check-config`, then `rivetd --config` on a temp dir, `/livez`, `/readyz`); `SystemTest.AnInvalidConfigurationIsRejectedBeforeStarting` (exit 3, nothing created) | passing |
| 3 | A topic with multiple partitions can be created | `SystemTest.StartsFromAValidatedConfigAndServesAMultiPartitionTopic`; `ServerTest.TopicAdministrationOverTheWire` | passing |
| 4 | Two producers publish distinguishable binary messages concurrently | `SystemTest.ConcurrentProducersAreReadBackInOrderPerPartition` (two SDK clients, payloads with NUL, 0xFF and newlines); `ServerTest.PublishAndFetchCarryBinaryPayloadsIntact` | passing |
| 5 | Consumers receive the expected messages in per-partition order | `SystemTest.ConcurrentProducersAreReadBackInOrderPerPartition` (dense offsets, every acknowledgement at its offset, each producer's order kept); `ServerTest.PipelinedPublishesToOnePartitionAreAppendedInOrder` | passing |
| 6 | Committed consumer positions survive restart | `SystemTest.CommittedPositionsSurviveRestartsAndConsumersResumeWithoutSkipping` (SIGTERM and SIGKILL restarts); `CatalogFaultTest.EveryPromiseSurvivesACrashAfterEveryMutation`; `BrokerTest.GroupCommitsAreFencedBoundedAndDurable` | passing |
| 7 | A consumer resumes from the documented position without silently skipping unprocessed records | `SystemTest.CommittedPositionsSurviveRestartsAndConsumersResumeWithoutSkipping` (resumes at the committed next offset after SIGTERM and SIGKILL restarts; nothing before it redelivered, nothing after it skipped); `ConsumerTest.CommitsSurviveARestartAndConsumptionResumesWithoutSkipping` (the SDK `Consumer` doing the same itself) | passing |
| 8 | Abrupt process termination preserves records previously acknowledged in durable mode | `SystemTest.AcknowledgedPublishesSurviveSigkillAtSeededPoints` (SIGKILL during concurrent publishing at three seeded points, segments rolling; every acknowledged record present with identical bytes, nothing unsent present); `PartitionCrashSweep.*` (a crash after every storage mutation) | passing for process termination; power loss is not tested (`delivery.md` §9) |
| 9 | A truncated tail is handled according to the recovery policy | `SystemTest.ATornTailIsTruncatedAtRestart` (rivet-admin reports it, startup truncates it, complete batches kept); `PartitionCrashSweep.TornWriteAtEveryWriteIsRecovered`; `PartitionLogTest.RestartTruncatesTornTailOfActiveSegment` | passing |
| 10 | Mid-log corruption is reported and handled safely | `SystemTest.MidLogCorruptionMakesOnlyThatPartitionUnavailable` (`/readyz` 503 naming the partition, `partition_unavailable` for it, other partitions serve, `rivet-admin verify` reports the position); `VerifyTest.DetectsMidLogCorruptionInTheActiveSegment` | passing |
| 11 | A failed synchronisation does not produce a false durable acknowledgement | `SystemTest.AFailedSyncFailsThePartitionWithoutADurableAcknowledgement` (rivetd runs with an `LD_PRELOAD` shim, `tests/system/support/sync_failure_shim.cpp`, that makes `fsync` and `fdatasync` fail with EIO for one partition's directory once armed: the publish is answered `storage_failure` (`outcome_unknown` in the SDK), no later publish is acknowledged, `/readyz` and `rivet_topic_failed_partitions` name the partition, another partition keeps acknowledging durable, and after SIGKILL and a restart without the shim every record acknowledged before the failure is at its offset and nothing but the publishes in doubt follows); `PartitionWorkerTest.FailedSyncNeverAcknowledges`; `PartitionLogFaultTest.FailedSyncFailsThePartitionAndExposesNothing`; `CatalogMetadataFaultTest.FailedMetadataSyncMakesTheCatalogUnavailable` (in-process, with the fault-injecting file system) | passing (the process-level failure is injected at the libc call, not by a device; a failed *metadata-log* sync is shown in-process only; the system test is skipped under ASan and TSan, whose runtimes must load before a preloaded library) |
| 12 | A slow consumer causes bounded backpressure rather than uncontrolled memory growth | `LimitsTest.ASlowConsumerCannotGrowTheServersBuffers`; `LimitsTest.AtTheInFlightLimitRequestsAreDelayedNotFailed`; `PartitionWorkerTest.PendingByteLimitRejectsInsteadOfQueueing`; measured against a real `rivetd` by `rivet-bench slow-consumer` (stalled readers; `docs/benchmarks/results.md`) | passing (tests in-process; the process-level evidence is a benchmark, not a test) |
| 13 | A stale group member cannot commit positions using an expired generation | `SystemTest.ACommitWithAStaleGenerationIsRejected` (`rebalance_required` for an older generation, nothing persisted; the pre-restart member refused after a restart); `GroupCoordinatorTest.CommitFencingChecks` | passing |
| 14 | Retention and concurrent readers interact safely | `RetentionConcurrency.ReadersNeverSeePartialOrForeignDataWhileSegmentsAreRemoved`; `PartitionLogTest.ReaderPinnedBeforeRetentionStillReadsRemovedSegment`; `PartitionWorkerTest.MaintenanceAppliesRetention`; measured against a real `rivetd` by `rivet-bench retention` (readers check every fetch is contiguous; `docs/benchmarks/results.md`) | passing (tests in-process; the process-level evidence is a benchmark, not a test) |
| 15 | Unauthorized users cannot publish, consume, or administer protected resources | `SecurityTest.AClientWithoutAValidCredentialCanDoNothing` (no token, an unknown token and a malformed one: `unauthenticated`, nothing written, no token in the log); `SecurityTest.EachPrincipalCanDoOnlyWhatItsGrantsAllow` (`rivetd` with `require_authentication`, a credentials file from `rivetd --generate-credential` and an ACL file; administration, publishing, consuming, describing, joining and committing each allowed exactly where granted and `permission_denied` elsewhere, with nothing denied left in the logs); `SecurityTest.RevocationOnSighupTakesEffectWithoutARestart` (withdrawn grants apply to open connections, a withdrawn token opens no new session) | passing |
| 16 | Malformed and oversized frames are rejected without crashes or excessive allocations | `ServerTest.AnOversizedFrameIsRefusedFromItsHeaderAlone`; `ServerTest.AMalformedBodyIsAnsweredThenTheConnectionCloses`; `FrameDecoder.HostileDeclaredLengthsAreRejectedWithoutAllocating`; fuzz target `frame_decoder` (CI `fuzz smoke`, nightly) | passing |
| 17 | A consistent backup restores into a clean directory and reproduces the expected logical state | `SystemTest.ABackupRestoredIntoANewDirectoryServesTheSameDataAndPositions` (rivet-admin backup, verify, restore; rivetd on the restored directory serves the same configs, records and positions); `BackupTest.RestoreReproducesTheLogicalState`; `BackupTest.AnInterruptedRestoreNeverLeavesAnOpenableDataDirectory` | passing |
| 18 | A conflicting server process cannot open the same data directory for writing | `SystemTest.ASecondServerOnTheSameDataDirectoryExitsNamingTheLockHolder` (exit 4, holder's pid in the message); `PosixFileSystemTest.LockIsExclusiveAcrossProcesses`; `AdminCliTest.ToolsRefuseADirectoryLockedByAnotherProcess` | passing |
| 19 | The installed SDK builds and runs in an external sample project | `SdkPackage.FindPackageConsumer` (`tests/package/`: installs the SDK into a scratch prefix, configures and builds `tests/package/consumer`, a separate CMake project that only does `find_package(rivet)`, and runs it against a real broker and server hosted by `rivet_test_server_host`); `SdkExamples.ProducerAndConsumer` and `SdkExamples.IdempotentConsumer` (the `examples/` programs against a real server) | passing |
| 20 | The delivered source and history audit reports actual values with exclusions | `tools/audit/rivet_audit.py` (CI job `source and history audit`, artifact `audit`); its tests `python3 -m unittest discover -s tools/audit` | passing |

Summary: 20 passing (8 for process termination, not power loss; 11 with the
sync failure injected at the libc call; 12 and 14 tested in-process, with
process-level measurements from `rivet-bench`), 0 partial, 0 pending.

Supporting evidence that is not a single scenario: the fault-injection and
crash campaigns (`docs/development/recovery-testing.md`), the fuzz targets
(`docs/development/fuzzing.md`), sanitizer builds of the whole suite
(`asan`, `tsan` CI jobs), `rivet-admin verify` for offline integrity checks
(`docs/operations/rivet-admin.md`), and the benchmarks
(`docs/benchmarks/`).

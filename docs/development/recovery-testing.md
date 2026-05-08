# Recovery testing

`tests/recovery/` checks what Rivet promises about failures
(`docs/contracts/delivery.md` §§3–4, 8, 10, 13; `docs/contracts/metadata.md`)
against the real storage and catalog code on real files. Only the
filesystem is substituted, by `test::FaultInjectionFileSystem`
(`tests/support/fault_injection_file_system.hpp`), which wraps
`posix_file_system()` and can:

* fail the *n*th to *n+k*th call of one operation on matching paths, with a
  chosen error code;
* let a prefix of a `write_at` reach the file before failing (a short write);
* store writes only up to a byte budget, then fail with `no_space`;
* crash: from a chosen point on, every mutating call fails without touching
  the disk, as if the process had died.

A crash models **process death**: everything that reached the wrapped file
system stays, synced or not. Power loss (unsynced data disappearing) is not
modelled, so these tests cannot show what survives an OS crash; they show
that recovery handles every on-disk state a process crash can leave.

```sh
ctest --preset dev -L recovery               # every change; ~30-60 s
ctest --preset stress                        # release tree, label stress
RIVET_STRESS_SEED=1234 RIVET_STRESS_SEEDS=1 ctest --preset stress
```

## The invariant

`AcknowledgementModel` (`partition_workload.hpp`) records what the code under
test returned and checks a restarted partition against it:

* every acknowledged record is present at its offset with its value, unless
  retention had already moved the log start past it. Acknowledged means a
  successful `sync()` for `fsync` topics and a successful `append()` for
  `os-buffered` ones (a process crash keeps written bytes);
* every record present was appended at that offset, offsets are contiguous,
  and the HWM equals the log end;
* nothing acknowledged was lost to retention that had not reached it;
* no `*.deleted` or `*.tmp` file is left behind.

In the running process it also checks that a failed sync fails the
partition and exposes nothing, and that clean write failures (`no_space`,
`io_error`) leave the partition healthy and the log end unchanged.

The catalog campaigns use the same idea: an acknowledged creation exists with
all its partition directories unless its deletion began, a present topic
matches one creation attempt, an acknowledged deletion stays deleted, startup
leaves no topic half-deleted and no unknown directory, and each committed
position is the last acknowledged one or a later attempt.

## Campaigns

| Test | What it does |
| --- | --- |
| `PartitionCrashSweep.AcknowledgedRecordsSurviveACrashAfterEveryMutation` | Three seeded workloads (appends, syncs, age and size rolls, size retention; 99–135 mutations) run once per crash point `crash_after(0..N)`, then restart. |
| `PartitionCrashSweep.TornWriteAtEveryWriteIsRecovered` | At every `write_at` (batches, segment headers, index files), 37 or 100 bytes land, then the process dies. |
| `PartitionCrashSweep.RecoveryInterruptedByASecondCrashStillRecovers` | After each first crash, recovery itself is crashed at each of its mutations, then run again. |
| `PartitionLogFaultTest.*`, `RollFaultTest.*` | Failed `sync_data`; short write and ENOSPC mid-batch and before any byte; failed truncate after a failed write; six roll faults; the barrier order of a roll; a crash between retention's rename and unlink; `os-buffered` with a failed sync. |
| `CatalogFaultTest.EveryPromiseSurvivesACrashAfterEveryMutation` | Create, commit, snapshot, two-phase delete, recreate, config update, a deletion left for startup, and enough commits to roll and compact the metadata log (137 mutations), crashed at every point. |
| `CatalogFaultTest.StartupInterruptedByASecondCrashStillRecovers` | Startup (replay, `server_started`, resumed deletion, orphan cleanup) crashed at each of its mutations. |
| `CatalogMetadataFaultTest.*` | A failed metadata sync makes the catalog unavailable for good; a clean ENOSPC does not; a failed snapshot loses nothing. |
| `SystemTest.AFailedSyncFailsThePartitionWithoutADurableAcknowledgement` (label `system`) | The real `rivetd` with `tests/system/support/sync_failure_shim.cpp` preloaded, which fails `fsync` and `fdatasync` with EIO for one partition directory once a trigger file names it. The publish is answered `storage_failure`, nothing later is acknowledged, `/readyz` names the partition while another one keeps acknowledging durable, and after SIGKILL and a restart without the shim every acknowledged record is at its offset. The failure is injected at the libc call, not by a device. Skipped under ASan and TSan, whose runtimes must load before any preloaded library. |
| `PartitionCrashStress.*` (label `stress`) | The first two sweeps on 120-step workloads for seeds `RIVET_STRESS_SEED..` (default 1000, 4 seeds); the nightly run uses the date as the seed. |

Workloads use `std::mt19937_64` and plain `%` for choices, whose output the
standard fixes, so a seed means the same workload with every toolchain.
Failure messages name the seed and the crash point; a sweep stops at its
first failing point. Each test records its counts (mutations, segments
created and removed, restarts) as gtest properties:
`--gtest_output=xml:<file>` shows them.

## Are the checks strong enough?

The checks were run against deliberately broken copies of the code. Each of
these planted defects made at least one campaign fail:

* storage: HWM advanced before the sync result was known; a failed write not
  truncated; `*.deleted` not removed at startup; a roll that creates the new
  segment before sealing the old one; a torn tail treated as corruption;
  recovery losing the last byte of the active segment;
* catalog: the journal entry written before the topic's directories; orphan
  directories kept; state applied before the metadata sync; log compaction
  before the snapshot is durable; deletions not resumed at startup.

Repeat the exercise when changing the model or the workloads.

## Recorded defects

A `DISABLED_` test documents a defect that is not fixed yet; remove the
prefix with the fix.

* `PartitionLogFaultTest.DISABLED_RestartExposesUnsyncedFsyncRecordsOnlyAfterSyncingThem`:
  after a process crash, recovery of an `fsync` partition makes records that
  were written but never synced visible without syncing them, so an OS crash
  could still remove records consumers have seen (delivery contract §4).
* `DataDirectoryCrashTest.DISABLED_InterruptedInitialisationCanBeCompleted`:
  a crash during first-time initialisation, after a subdirectory exists and
  before `FORMAT` is in place, leaves a directory that `create_if_missing`
  refuses permanently.

Run them with `--gtest_also_run_disabled_tests`.

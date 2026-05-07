# Format compatibility and upgrades

This release (0.1, a development release) defines version 1 of every
persistent and wire format. There is no earlier version to upgrade from, so
this document states the rules future versions follow and what this build
does when it meets something it does not understand.

## What is versioned

| Structure | Version field | Where specified |
| --- | --- | --- |
| Data directory layout | `FORMAT` marker text (`rivet-data-directory 1`) | `docs/contracts/metadata.md` |
| Segment files | header `format_version`, and `flags` (unknown bits refused) | `docs/contracts/storage-format.md` |
| Record batches (disk and wire) | header `format_version` | `docs/contracts/storage-format.md` |
| Segment indexes | header `format_version` | `docs/contracts/storage-format.md` |
| Recovery checkpoints (`.ckp`) | header `format_version` | `docs/contracts/storage-format.md` |
| Repair intent (`REPAIR`) | header version | `docs/contracts/storage-format.md`, `src/storage/repair_apply.hpp` |
| Backup manifest (`MANIFEST`) | first line `rivet-backup 1` | `docs/operations/backup-and-restore.md` |
| Catalog snapshot | header `version` | `docs/contracts/metadata.md` |
| Metadata-log entries | entry `type` (unknown types refused) | `docs/contracts/metadata.md` |
| Frames | header `version` (frame layer, fixed at 1) | `docs/contracts/wire-protocol.md` |
| Protocol messages | protocol version negotiated in Hello | `docs/contracts/wire-protocol.md` |

## Behaviour on unknown versions

* **Data directory.** A `FORMAT` marker naming another version makes
  `rivetd` refuse to start with `unsupported_format` before it opens any
  other file. Nothing is modified.
* **Segments, batches, snapshots.** An unknown version fails with
  `unsupported_format` naming the file. For a partition that means the
  partition starts in the failed state; for the catalog snapshot it means the
  server does not start.
* **Segment flags.** A segment header with a flag bit this build does not
  know is refused like an unknown version: the flag may change what the
  offsets mean (bit 0 declares an offset gap left by a repair).
* **Indexes and recovery checkpoints.** Both are derived data. An unknown or
  damaged index is rebuilt from its segment. An unknown or damaged
  checkpoint is removed, and the active segment is scanned in full.
* **Repair intent.** Any `REPAIR` file makes recovery refuse its partition
  without touching a file. `rivet-admin repair --apply` refuses an intent of
  an unknown version with `unsupported_format` instead of guessing at its
  steps; finish it with the release that wrote it.
* **Backups.** `backup --verify` and `restore` refuse a manifest of another
  version with `unsupported_format`. A backup of another data directory
  format is reported as an error finding and is not restored.
* **Metadata-log entries.** An unknown entry type stops startup with
  `unsupported_format`: skipping it could lose a topic deletion or a
  committed position.
* **Wire.** Hello selects the highest protocol version both sides support or
  fails with `unsupported_version`, naming both ranges.

**Entry types added during 0.1 development.** `topic_partitions_added` (type 7)
is written only when partitions are added to a topic. A data directory in
which that never happened contains no type-7 entry and is unaffected. One in
which it did is refused, as above, by any build that predates the entry type.

## Rules for future versions

1. A new version of an on-disk structure is introduced only together with a
   reader for the previous version. Old data is never rewritten in place by
   an upgrade; new segments are written in the new format as the log rolls.
2. A change that a previous release cannot read (new `FORMAT` version, new
   metadata entry type) is a one-way upgrade. Its release notes say so, and
   the operator backs up the data directory first (`rivet-admin backup`).
3. Downgrade is supported only between releases that write the same
   `FORMAT` version and no unknown entry types.
4. Error codes and message types keep their numeric values forever; new ones
   take new values.

## Checking a data directory against a release

`rivet-admin info DATA_DIR` lists every format version present next to the
versions the build running it reads ([rivet-admin.md](rivet-admin.md#info)).
Run the `rivet-admin` of the release you are moving to:

* exit 0: its `rivetd` reads everything present;
* exit 1: the report names each version it cannot read, with a count and
  the first file. Do not start that release on the directory.

It reads headers and the metadata log, not topic data; `--scan-batches`
also reads the header of every batch in topic data. Before a downgrade, this is how to
see that the newer release has not written a structure the older one
cannot read (rule 3 above).

## Upgrading a server, as of 0.1

There is no prior release, so the procedure is the general one:

1. Take a consistent backup and verify it
   ([backup-and-restore.md](backup-and-restore.md)).
2. Stop `rivetd` (SIGTERM; it syncs `os-buffered` data and closes
   partitions).
3. Install the new binaries and run `rivetd --check-config` against the
   existing configuration (unknown or renamed options fail here), and the
   new `rivet-admin info DATA_DIR` (a format version it cannot read fails
   here, before anything is opened for writing).
4. Start `rivetd` and check `/readyz` and the startup log
   (`catalog_recovered`, `partitions_recovered`).

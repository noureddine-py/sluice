# Backup and restore

`rivet-admin backup` backs up a data directory **offline**: `rivetd` must
be stopped. A backup captures exactly the state the server would recover at
its next start, and a restore reproduces that state in a new directory.

An **online** backup of a running broker (below) produces the same layout
and manifest and is verified and restored the same way. It is implemented
(`operations::backup_live`) but not yet reachable by operators: the server
request and `rivetctl` command that trigger it are in progress. Until they
land, take backups offline.

## Taking a backup

```sh
systemctl stop rivetd                    # or SIGTERM: syncs os-buffered topics, closes partitions
rivet-admin backup /var/lib/rivet /backups/rivet-2026-11-15
rivet-admin backup --verify /backups/rivet-2026-11-15
systemctl start rivetd
```

`backup` holds a shared lock on the data directory's `LOCK` for its whole
run, so it refuses to start while `rivetd` holds it, and `rivetd` cannot start
until the backup has finished. It writes nothing in the data directory. The destination must not exist; its parent must. The backup
needs as much space as the recovered data, and takes as long as reading it
twice (one pass checks it, one copies it).

## What is in a backup: the snapshot boundary

The boundary is **the state startup would recover**, computed by the same
read-only inspection as `rivet-admin verify`:

* `FORMAT`;
* `meta/snapshot` (if there is one) and every metadata-log segment, each cut
  at the end recovery keeps;
* for every partition of every active topic, every segment from the log
  start offset, cut at the end recovery keeps: a torn tail (an unfinished
  write that startup would truncate) is left out;
* each sealed segment's index, if it validates against its segment;
  otherwise it is left out and the restored server rebuilds it.

Left out on purpose: `LOCK`; topics being deleted (the catalog still records
the deletion, and the restored server finishes it, as the original would
have); `trash/`, orphaned topic directories, `*.deleted`/`*.tmp` leftovers and
unknown files (startup would remove or ignore them).

Because the server is stopped and the lock held, nothing changes while
files are copied, and the catalog (topics, configurations, committed group
positions, incarnation) is consistent with the partition logs it describes.
The backup includes records that were written but not yet synced when the
server last stopped, exactly as recovery would keep them; after a clean
`SIGTERM` shutdown there are none.

If the source is damaged in a way that would stop startup or fail a
partition (any `verify` **error**), `backup` refuses, names the findings and
exits 1 without writing anything. Fix or accept the damage first (see the
corrupt-segment runbook); a backup never silently drops part of a partition.

## The manifest

Every file is written and synced, its directory entries are synced, and only
then is `MANIFEST` written, atomically (temporary file, sync, rename,
directory sync). **A backup without `MANIFEST` is incomplete** (an interrupted
backup) and is refused by `backup --verify` and `restore`.

`MANIFEST` is text, one record per line, fields separated by single spaces:

```
rivet-backup 1
created_ms 1763208000000
data_format rivet-data-directory 1
incarnation 7
metadata_log 21 35
snapshot 26
topic 1 2 fsync orders
topic 2 1 os-buffered events
partition 1 0 0 90
partition 1 1 0 20
partition 2 0 0 13
file 23 7a1c…e0 FORMAT
file 612 41d9…3b meta/snapshot
file 1001 9e0f…c4 meta/log/00000000000000000021.log
file 1019 c27d…88 topics/1/0/00000000000000000000.log
file 48 5b1e…07 topics/1/0/00000000000000000000.idx
end 0c4f…9a
```

| Line | Fields |
| --- | --- |
| `rivet-backup` | manifest version (1); another version is refused as `unsupported_format` |
| `created_ms` | wall-clock time of the backup |
| `data_format` | the source's `FORMAT` marker; restore requires this build's format |
| `incarnation` | the catalog's incarnation at backup time |
| `metadata_log` | first and end offset of the metadata log |
| `snapshot` | the snapshot's applied offset, or `none` |
| `topic` | id, partition count, durability, name (one per active topic) |
| `partition` | topic id, index, log start offset, log end offset (one per partition) |
| `file` | size in bytes, SHA-256 (lower-case hex), path relative to the backup |
| `end` | SHA-256 of every byte of the manifest before this line |

The `end` digest detects a truncated or edited manifest. Paths are accepted
only in the shapes a backup contains (`FORMAT`, `meta/snapshot`,
`meta/log/<base>.{log,idx}`, `topics/<id>/<index>/<base>.{log,idx}`), and
every partition file must belong to a listed partition, so a manifest cannot
make restore write outside its target.

## Verifying a backup

`rivet-admin backup --verify BACKUP` re-reads every listed file and checks
its size and SHA-256, and reports (as warnings) files in the backup that the
manifest does not list. Run it after taking a backup and before relying on
one; exit 1 names every damaged or missing file.

The digests detect accidental damage (bit rot, truncated copies). The
manifest is not signed: someone able to rewrite the backup can rewrite the
manifest too. Protect backups like the data directory itself.

## Restoring

```sh
rivet-admin restore /backups/rivet-2026-11-15 /var/lib/rivet-restored
rivet-admin verify /var/lib/rivet-restored
# point data_dir at it, then start rivetd
```

The target must not exist (an existing directory, even an empty one, is
refused with exit 3); its parent must. Restore:

1. verifies the whole backup first (as `backup --verify`) and refuses,
   naming the damaged files, if anything is wrong; nothing is created;
2. copies everything except `FORMAT` into `<target>.restoring-<random>`,
   checking each file's digest again while copying, and syncs it all;
3. renames that directory to `<target>` and syncs the parent;
4. writes `FORMAT` into `<target>`, atomically. This is the commit point:
   only now does `<target>` open as a data directory.

An interrupted restore therefore never leaves anything `rivetd` would open:
either a `<target>.restoring-…` directory, or a `<target>` without `FORMAT`
(which `rivetd` refuses even with `create_data_dir = true`, because it is not
empty). See the interrupted-restore runbook.

When `rivetd` first opens the restored directory it records a new
incarnation, rebuilds any index the backup did not include, and finishes the
deletion of topics that were being deleted. Topics, their configurations,
every partition's records (byte for byte, from the same log start offset)
and committed group positions are those of the source.

## Online backup: the live boundary

An online backup copies a running broker without stopping publishes,
fetches or offset commits. Its boundary is captured in two steps, in this
order:

1. **The catalog** (topics, configurations, committed group positions,
   incarnation) at one instant, with the metadata commit pipeline idle. It
   is written as a fresh `meta/snapshot` with an empty metadata log starting
   where the snapshot ends, so the restored server replays nothing.
2. **Every partition** of every topic active in that catalog, a moment
   later: the records below its high watermark. Bytes past the high
   watermark are never copied, so for `fsync` topics everything in the
   backup was durable; for `os-buffered` topics it was written.

High watermarks only grow, so every committed position in the backup lies
within the records it holds. Partitions are captured one after another,
not at one instant together: as everywhere in Rivet, order is defined
within a partition only. Topic creation, deletion and configuration changes
wait while the boundary is captured (not while data is copied). The copied
segments are pinned: if retention or a topic deletion removes them during
the copy, the backup still reads them in full. A topic deleted after the
capture is therefore in the backup, as it was at the boundary.

A sealed segment's index is written from the server's memory; the active
segment is cut at the high watermark and the restored server rebuilds its
index, as after any restart. A failed partition or catalog makes the backup
fail rather than omit it. The destination must not exist and must not lie
inside the data directory; a failed backup leaves a directory without
`MANIFEST`, which `backup --verify` and `restore` refuse.

## Limits

* **Online backup not yet exposed.** See above; offline backups make the
  server unavailable for their duration.
* **Whole directory only.** No per-topic backup or restore, no incremental
  backup, no compression, no encryption.
* **Same data format.** A backup restores only into a build that reads its
  `data_format`.
* Restore creates a new directory; it never overwrites or merges into an
  existing one.

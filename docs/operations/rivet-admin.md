# rivet-admin

`rivet-admin` inspects, exports, backs up, restores and repairs a data
directory without a running server. Every command is read-only towards the
data directory except `restore` (which only creates a new directory) and
`repair --apply` (the one deliberately destructive command).

```
rivet-admin verify [--json] [--no-lock] DATA_DIR
rivet-admin export --topic NAME [--partition N] [--from OFFSET] [--to OFFSET] [--no-lock] DATA_DIR
rivet-admin backup DATA_DIR DEST
rivet-admin backup --verify BACKUP
rivet-admin restore BACKUP TARGET
rivet-admin repair [--json] DATA_DIR
rivet-admin repair --apply --quarantine DIR [--json] DATA_DIR
rivet-admin --version | --help
```

Options are exact: `--name VALUE` or `--name=VALUE`, each at most once;
anything unknown is a usage error. Numbers are decimal.

| Exit code | Meaning |
| ---: | --- |
| 0 | Success. For `verify` and `backup --verify`: nothing to report. For `repair`: nothing is left to do. |
| 1 | Findings: the data directory or backup is damaged, or an operation was refused because of damage. Details on stdout (`verify`, `backup --verify`, `repair`) or stderr. For `repair`: a plan awaits `--apply`, a partition cannot be repaired, or applying failed. |
| 2 | Usage error. |
| 3 | Cannot open or operate: the path is missing or not a data directory, the data format is unsupported, the directory is locked by `rivetd`, the destination already exists, or an I/O error. |

## The lock

`verify`, `export` and `backup` take a *shared* lock on the data directory's
`LOCK`. It excludes `rivetd`'s exclusive lock, so the tools refuse to run
while the server is up and the server cannot start while they read, but any
number of tools may run at once:

```
rivet-admin: unavailable: /var/lib/rivet/LOCK is locked by another process (pid 4182); stop rivetd first (or, for verify and export only, pass --no-lock ...)
```

`--no-lock` (verify and export only) reads a live directory without the lock.
The server may write while the files are read, so a torn tail or a short
final batch can appear that a stopped server would not have; the report says
the lock was not held. Backup never runs without the lock.

The shared lock never creates or writes `LOCK`: these commands modify no
file at all. A directory whose `LOCK` does not exist has never been opened by
`rivetd` (a fresh restore, for example); there is nothing to lock and the
report notes it. A directory without `FORMAT` is refused before `LOCK` is
looked at, so pointing the tool at the wrong path changes nothing.

## verify

Reads everything startup reads, and reports what startup would repair,
refuse or fail, without doing it:

* `FORMAT` (missing: exit 3; another version: exit 3, `unsupported_format`);
* the catalog: snapshot decode, then a replay of every metadata-log entry
  from the snapshot's offset, as startup does but without journaling a new
  incarnation; a metadata log that starts after the snapshot's offset; an
  entry type this build does not know ("written by a newer server?");
* every partition of every active topic: each segment's header; every batch
  of sealed *and* active segments checked for its checksum and record
  structure; offset continuity within and across segments; the active
  segment's tail (a torn tail startup would truncate, versus mid-log
  corruption, where a valid batch follows the damage); sealed-segment
  indexes (missing, rejected, or passing their checksums while pointing at
  the wrong batches: startup rebuilds all three);
* the active segment against its recovery checkpoint (ADR 0007), as startup
  judges it: damage inside the prefix the checkpoint records as durable, a
  segment shorter than that prefix, or a prefix that does not end on the
  recorded batch boundary would fail the partition (**error**, where without
  a checkpoint the same damage at the end would be a torn tail); a damaged
  checkpoint, or one for a segment that is no longer active, is a
  **warning** (startup removes it);
* around them: topic directories unknown to the catalog, `trash/` entries,
  `*.deleted` and `*.tmp` leftovers, unknown files.

Findings have a severity. **error**: data is at risk, or startup would fail
the partition or refuse to start. **warning**: startup repairs or ignores it
(torn tail, interrupted segment creation, a missing, rejected or disagreeing
index, leftovers, orphans).

`verify` does not reuse the storage code that writes and recovers segments:
that code repairs what it opens. It implements the documented format
(`docs/contracts/storage-format.md`) a second time, read-only, which also
makes it an independent check of the writer: a disagreement between the two
shows up as a finding. Topics being deleted are listed as notes; their files
are not checked because startup finishes the deletion.

### verify --json

One JSON object (`schema_version` 1):

```json
{"schema_version":1,"tool":"rivet-admin verify","data_dir":"/var/lib/rivet","locked":true,
 "clean":false,"summary":{"errors":1,"warnings":0},
 "catalog":{"usable":true,"snapshot_applied_offset":26,"metadata_log_start_offset":21,
            "metadata_log_end_offset":35,"entries_replayed":9,"incarnation":7,"topics":3},
 "partitions":[{"topic":"orders","topic_id":1,"partition":0,"segments":10,"log_start_offset":0,
                "log_end_offset":90,"records":90,"bytes":9056,"recovers":false}],
 "findings":[{"severity":"error","path":"topics/1/0/00000000000000000081.log","position":32,
              "message":"mid-log corruption: ...; a valid batch follows at position 291; ..."}],
 "notes":[]}
```

`snapshot_applied_offset` is `null` without a snapshot; `position` is `null`
when a finding is not about a byte position. Paths are relative to the data
directory. Strings escape every byte outside printable ASCII as `\u00XX`.

## export

Writes the records of one topic to stdout as JSON lines, partitions in index
order and records in offset order:

```json
{"topic":"events","partition":0,"offset":12,"timestamp_ms":1763208012345,"key":"dXNlci03","value":"a2V5ZWQ=","headers":[{"name":"dHJhY2U=","value":"YWJj"}]}
```

`key` is `null` for a record without one. Key, value and header names and
values are base64 (RFC 4648, padded), so arbitrary bytes round-trip.
`--from` is inclusive and `--to` exclusive; `--partition` selects one
partition. A count goes to stderr.

Export reads one batch at a time, so memory stays bounded by the largest
batch (at most 64 MiB) whatever the topic's size. It exports what startup
would keep: a torn tail is not exported. At damage that would fail the
partition it stops, reports the finding on stderr and exits 1; the records
before the damage have been written. To salvage the records after a damaged
segment, run again with `--from` set to the first offset after it (`verify`
shows the segment boundaries).

## backup, backup --verify, restore

See [backup-and-restore.md](backup-and-restore.md).

## repair

Repairs partitions whose log is damaged in the middle, which recovery
refuses to do on its own (delivery contract §8): it gives up exactly the
damaged byte ranges, keeps every valid record at its original offset, and
declares the offsets it lost as a gap so they are never assigned again
(storage format, "Offset gaps"; ADR 0006). Topics, configurations, other
partitions and committed consumer positions are unchanged. It is the
alternative to restoring a backup when the damage is confined to part of a
log and losing those records is acceptable.

**Plan first.** `rivet-admin repair DATA_DIR` takes the shared lock (like
`verify`) and prints, for each partition that needs anything, the damaged
byte ranges and why they are damaged, the offsets that will not exist
afterwards, any move of the log start offset, and every step it would take.
It changes nothing and exits 1 if a plan awaits `--apply`:

```
rivet-admin repair /var/lib/rivet: plan only; nothing was changed
  topic 'orders' (id 1) partition 0 (topics/1/0): needs repair: 1 damaged byte range, 3 offsets would be lost
    damage   00000000000000000009.log bytes [290, 549): batch at position 290: batch checksum mismatch at base offset 12: ...
    gap      offsets [12, 15) will not exist: offsets [12, 15) were in damaged bytes
    step  1  copy bytes [290, 549) of 00000000000000000009.log (259 bytes) to the quarantine directory
    step  2  create 00000000000000000015.log from bytes [549, 808) of 00000000000000000009.log (follows a gap)
    step  3  truncate 00000000000000000009.log to 290 bytes
    step  4  remove the stale index 00000000000000000009.idx (a fresh one is written at the end)
summary: 5 partitions checked, 1 needs repair, 0 cannot be repaired, 3 offsets would be lost
```

**Then apply.** `rivet-admin repair --apply --quarantine DIR DATA_DIR` takes
the exclusive lock, so `rivetd` must be stopped and cannot start while it
runs. It plans again (the plan is never stale), checks that every byte range
it will read still has the checksum it was planned with, and carries the
plan out. Every removed range is copied to
`DIR/<topic id>/<partition>/<segment file>.<begin>-<end>` and synced before
anything is changed. `DIR` must be outside the data directory; put it on
another device if the damage may be a failing disk. Partitions are
independent: one that cannot be repaired is reported and the others are
still repaired.

**What it repairs.** Mid-log corruption in the active or a sealed segment
(including several damaged ranges in one segment), damage running to the
end of a sealed segment, a damaged segment header (rewritten without loss
when the batches behind it are intact), junk bytes between valid batches
(removed without losing records), missing segment files (declared as a
gap), and an active segment that startup refuses because of its recovery
checkpoint: damage inside the checkpointed prefix is cut out like any other
damage, a segment shorter than the prefix is accepted as it is, and a
checkpoint that does not match the segment is removed. In the first two
cases the offsets up to the checkpoint's end were durable, so the repaired
log continues after them (an empty segment there declares the gap) rather
than assigning them again. Damage at the very start of a partition moves its log start offset
forward instead: consumers positioned before it get `offset_out_of_range`
and apply their reset policy.

**What it does not repair.** It reports these and changes nothing in that
partition: segments written by a newer server (unknown version or header
flags), overlapping segments, damage in the active segment followed only by
batches with *earlier* offsets (the number of records lost cannot be
known), a missing partition directory, and an unreadable catalog (no
partition is examined then). Restore those from a backup. Torn tails,
derived indexes and leftover files are left to startup, which already
handles them; the plan mentions them as notes.

**Interruptions.** Before changing a partition, `--apply` records its steps
in `topics/<id>/<p>/REPAIR`. Until the repair completes, `rivetd` refuses
that partition ("an interrupted repair is pending") and `verify` reports an
error. Running `repair --apply` again finishes the recorded steps (each
recognises when it is already done) in the quarantine directory it
recorded; a plan prints that directory. A REPAIR file that cannot be read
makes the partition unrepairable.

**After a repair.** The partition opens healthy and `verify` is clean, with
a note per gap. Consumers reading across a gap see offsets jump, as after
retention; consumers whose committed position lies in a gap continue at the
gap's end. Producer deduplication state for batches written before the
repair may be shorter than usual (delivery contract §7), so a producer that
retries a publish that was in doubt across the repair may write it twice.

### repair --json

One JSON object (`schema_version` 1):

```json
{"schema_version":1,"tool":"rivet-admin repair","data_dir":"/var/lib/rivet","applied":false,
 "quarantine":null,"clean":false,"catalog_usable":true,
 "summary":{"partitions_checked":5,"needing_repair":1,"unrepairable":0,"lost_offsets":3},
 "partitions":[{"topic":"orders","topic_id":1,"partition":0,"path":"topics/1/0",
   "interrupted":false,"needed":true,"lost_offsets":3,"log_start_before":0,"log_start_after":0,
   "log_end":90,
   "damage":[{"segment":"00000000000000000009.log","begin":290,"end":549,"reason":"..."}],
   "gaps":[{"begin":12,"end":15,"reason":"..."}],
   "steps":[{"action":"quarantine","description":"...","source":"00000000000000000009.log",
             "target":"00000000000000000009.log","begin":290,"end":549,"follows_gap":false}],
   "unrepairable":[],"notes":[],"outcome":null,"error":null}],
 "catalog_findings":[],"notes":[]}
```

`action` is one of `quarantine`, `create_segment`, `rewrite_header`,
`truncate`, `remove_segment`, `remove_index`. After `--apply`, `quarantine`
is the absolute directory and each repaired partition has an `outcome`
(`steps_run`, `steps_already_done`, `bytes_quarantined`, `bytes_copied`);
a partition whose repair failed has an `error` string.

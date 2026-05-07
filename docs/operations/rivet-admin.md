# rivet-admin

`rivet-admin` checks, inspects, exports, backs up, restores and repairs a
data directory without a running server, and reports which format versions
it holds. Every command is read-only towards the data directory except
`restore` (which only creates a new directory) and `repair --apply` (the one
deliberately destructive command).

```
rivet-admin verify [--json] [--no-lock] DATA_DIR
rivet-admin export --topic NAME [--partition N] [--from OFFSET] [--to OFFSET] [--no-lock] DATA_DIR
rivet-admin backup DATA_DIR DEST
rivet-admin backup --verify BACKUP
rivet-admin restore BACKUP TARGET
rivet-admin repair [--json] DATA_DIR
rivet-admin repair --apply --quarantine DIR [--json] DATA_DIR
rivet-admin inspect [--json] [--no-lock] [--as KIND] [--records] [--preview BYTES]
                    [--limit N] [--around POSITION] [--context BYTES] PATH
rivet-admin info [--json] [--no-lock] [--scan-batches] DATA_DIR
rivet-admin --version | --help
```

Options are exact: `--name VALUE` or `--name=VALUE`, each at most once;
anything unknown is a usage error. Numbers are decimal.

| Exit code | Meaning |
| ---: | --- |
| 0 | Success. For `verify` and `backup --verify`: nothing to report. For `repair`: nothing is left to do. For `inspect`: the file decoded completely and agrees with what it describes. For `info`: this build reads every format version present. |
| 1 | Findings: the data directory or backup is damaged, or an operation was refused because of damage. Details on stdout (`verify`, `backup --verify`, `repair`, `inspect`, `info`) or stderr. For `repair`: a plan awaits `--apply`, a partition cannot be repaired, or applying failed. For `inspect`: the file is damaged, disagrees with its segment, or is a pending repair. For `info`: a version this build cannot read is present. |
| 2 | Usage error, including an `inspect` option that does not apply to the kind of file, and a file name whose kind `inspect` cannot tell without `--as`. |
| 3 | Cannot open or operate: the path is missing or not a data directory, the data format is unsupported, the directory is locked by `rivetd`, the destination already exists, or an I/O error. |

## The lock

`verify`, `export`, `backup`, `inspect` and `info` take a *shared* lock on
the data directory's `LOCK`. It excludes `rivetd`'s exclusive lock, so the tools refuse to run
while the server is up and the server cannot start while they read, but any
number of tools may run at once:

```
rivet-admin: unavailable: /var/lib/rivet/LOCK is locked by another process (pid 4182); stop rivetd first (or, for verify and export only, pass --no-lock ...)
```

`--no-lock` (verify, export, inspect and info) reads a live directory
without the lock.
The server may write while the files are read, so a torn tail or a short
final batch can appear that a stopped server would not have; the report says
the lock was not held. Backup never runs without the lock.

The shared lock never creates or writes `LOCK`: these commands modify no
file at all. A directory whose `LOCK` does not exist has never been opened by
`rivetd` (a fresh restore, for example); there is nothing to lock and the
report notes it. A directory without `FORMAT` is refused before `LOCK` is
looked at, so pointing the tool at the wrong path changes nothing.
`inspect` and `info` take the lock whatever `FORMAT` says, so a directory
of another layout version can still be looked at; `inspect` finds the data
directory by walking up from the file to the nearest `FORMAT`, and a file
outside any data directory (a copy, a quarantined range) is read without a
lock.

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

## inspect

Shows one file of a data directory, structure by structure, to look at what
`verify` found before choosing between a restore, `repair` and `export`
(runbook: [corrupt segment or failed partition](runbooks.md#corrupt-segment-or-failed-partition)). The kind of file
follows from its name; `--as segment|index|checkpoint|repair-intent|snapshot|metadata-log|format`
gives it for a copy with another name. Nothing is written.

| Path | Shows |
| --- | --- |
| `topics/<id>/<p>/<base>.log`, `meta/log/<base>.log` | The header (magic, version, flags with `follows_gap`, base offset, creation time, stored and computed checksum). Then every batch: byte position, length, first and last offset, record count, first and maximum timestamp, attributes, compression, producer id, epoch and base sequence, and CRC. `--records` adds the records, with keys and values escaped (printable ASCII kept, `\n`, `\t`, `\\`, `\xNN` otherwise) and cut to `--preview` bytes (default 64, at most 4096). |
| `<base>.idx` | Header and entries with stored and computed checksums; the verdict of the decoder `rivetd` uses; whether every entry points at the start of a batch with the right offset and running maximum timestamp. |
| `<base>.ckp` | The same for a recovery checkpoint, plus its durable size, next offset and producer batches checked against the segment, and whether it belongs to the partition's last segment (startup removes any other). |
| `topics/<id>/<p>/REPAIR` | The quarantine directory and every recorded step, each `done`, `pending` or `blocked`, judged as `repair --apply` judges it when it resumes. |
| `meta/snapshot` | Header, payload checksum, and the catalog it holds: next topic id, incarnation, topics with their configuration, committed positions. |
| `meta/log` (the directory) | Every metadata-log entry decoded (`server_started`, `topic_created`, ...), and the first one replay would stop at. |
| `FORMAT` | The marker against the one this build reads. |

**Damage.** Every batch is checked as startup checks it: the header, the
declared length against the file, the checksum, and the records. At the
first batch that fails, the reason is recorded. The scan then resumes at the
next checksum-valid batch, so damage is reported as byte ranges
(`bytes [290, 549) are damaged: checksum: ...; valid batches follow`). A
range that runs to the end of the file with nothing valid after it is what
startup calls a torn tail when it is the active segment. For the other
kinds, the fields are read one by one for as long as the bytes allow. When
a file is cut short or inconsistent, the output says at which byte decoding
stopped and why (`entry 3 of 9 needs 16 bytes at byte 80, but only 5
remain`). The authoritative decoder's verdict is shown alongside.

**Around a position.** `--around P` (segments) answers "what is at byte
P", the question a `verify` finding raises: whether P is inside a valid
batch, a damaged range, the header or past the end; the last valid batch
before it and the first after it; and a hex dump of up to `--context`
bytes (default 256, at most 4096) on each side, kept inside the batch or
damaged range. Totals and damage still cover the whole file.

**Bounds.** A segment is read a chunk at a time, holding at most one batch
(64 MiB at most) in memory. `--limit N` (default 1000) caps the batches,
records, entries or steps listed; the rest are still counted and checked.

### inspect --json

One JSON object (`schema_version` 1). The member named after the kind holds
the body, and it is the only one present:

```json
{"schema_version":1,"tool":"rivet-admin inspect","path":"/var/lib/rivet/topics/1/0/00000000000000000000.log",
 "data_dir":"/var/lib/rivet","relative":"topics/1/0/00000000000000000000.log","locked":true,
 "kind":"segment","clean":false,"problems":["bytes [32, 288) are damaged: checksum: ...; valid batches follow"],
 "segment":{...}}
```

`kind` is one of `segment`, `index`, `checkpoint`, `repair-intent`,
`snapshot`, `metadata-log`, `format`. The body member is named `segment`,
`index`, `checkpoint`, `repair_intent`, `snapshot`, `metadata_log` or
`format`. `data_dir` is `null` for a file outside any data directory.
`clean` is true exactly when `problems` is empty, which is also when the
exit code is 0. Fields that cannot be known are `null`. Strings escape
every byte outside printable ASCII. Shared shapes:

* *stop* `{"position", "reason"}` or `null`: where field decoding stopped.
* *batch* `{"position", "length", "base_offset", "last_offset",
  "record_count", "first_timestamp_ms", "max_timestamp_ms", "attributes",
  "compression", "producer": {"id", "epoch", "base_sequence"} | null,
  "crc"}`. With `--records`, it also has `"records": [{"offset",
  "timestamp_ms", "key_size" | null, "key", "value_size", "value",
  "headers"}]` and `"records_problem"`.
* *range* `{"begin", "end", "reason", "valid_batch_after"}`.
* *agreement* `{"segment_present", "segment_size", "valid_end",
  "problem"}`.

| Body | Members |
| --- | --- |
| `segment` | `file_size`, `name_base_offset`; `header` {`complete`, `magic`, `version`, `flags`, `follows_gap`, `base_offset`, `created_ms`, `reserved`, `stored_crc`, `computed_crc`, `problem`, `stop`}; `batches`, `records`, `valid_bytes`, `first_offset`, `last_offset`; `listed` [batch], `listing_truncated`; `damage` [range]; `offset_jumps` [{`position`, `expected`, `found`}]; `scan_cut_short`; `around`: `null` or {`position`, `where` (`batch`, `damage`, `header`, `end`), `containing` batch, `damage` range, `before` batch, `after` batch, `dump` {`begin`, `end`, `hex`}} |
| `index` | `file_size`, `name_base_offset`; `header` {`complete`, `magic`, `version`, `flags`, `base_offset`, `entry_count`, `segment_size`, `stored_header_crc`, `computed_header_crc`, `stored_entries_crc`, `computed_entries_crc`}; `entries_present`, `entries` [{`relative_offset`, `offset`, `position`, `max_timestamp_ms`}], `listing_truncated`, `first_non_monotonic`; `trailing_bytes`, `stop`, `verdict`, `agreement` |
| `checkpoint` | `file_size`, `name_base_offset`; `header` {`complete`, `magic`, `version`, `flags`, `base_offset`, `durable_size`, `next_offset`}; `entry_count` and the entry members of `index`; `producer_count`, `producers_present`, `producers` [{`producer_id`, `epoch`, `base_sequence`, `base_offset`, `record_count`}]; `crc_present`, `stored_crc`, `computed_crc`, `trailing_bytes`, `stop`, `verdict`, `for_active_segment`, `agreement` |
| `repair_intent` | `file_size`; `header` {`complete`, `magic`, `version`, `flags`}; `quarantine`; `step_count`, `steps_present`, `steps` [{`action`, `source`, `target`, `begin`, `end`, `header_flags`, `header_base_offset`, `header_created_ms`, `crc`, `description`, `status` (`done`, `pending`, `blocked`, or `null` when the intent does not decode), `note`}], `listing_truncated`; `done`, `pending`, `blocked`; `crc_present`, `stored_crc`, `computed_crc`, `trailing_bytes`, `stop`, `verdict` |
| `snapshot` | `file_size`; `header` {`complete`, `magic`, `version`, `flags`, `applied_offset`, `payload_length`, `payload_present`, `stored_payload_crc`, `computed_payload_crc`}; `trailing_bytes`, `stop`, `verdict`; `state`: `null` or {`next_topic_id`, `incarnation`, `topic_count`, `position_count`, `topics` [{`id`, `name`, `partitions`, `state`, `durability`, `retention_ms`, `retention_bytes`, `segment_bytes`, `segment_ms`, `max_batch_bytes`, `created_ms`}], `positions` [{`group`, `topic_id`, `partition`, `offset`, `generation`, `metadata`, `commit_time_ms`}]} |
| `metadata_log` | `segments`, `log_start_offset`, `log_end_offset`, `entries`; `listed` [{`offset`, `type`, `type_name`, `decodes`, `summary`}], `listing_truncated`; `first_undecodable` (an entry or `null`); `findings` [{`severity`, `path`, `position`, `message`}] |
| `format` | `content`, `expected`, `matches` |

`verdict` is `null` when the decoder `rivetd` uses accepts the file, and
otherwise its message. `magic` is the four bytes as text. Checksums are
unsigned integers.

## info

A compatibility report: every format version present in the data directory
next to the versions this build reads. Run the rivet-admin of the release
you are moving to, before an upgrade or a downgrade
([compatibility.md](compatibility.md)). Exit 0 means its `rivetd` reads
everything present. Exit 1 names each version it cannot read, with a count
and the first file.

```
rivet-admin info /var/lib/rivet (this build: rivet-admin 0.1.0)
  structure                     this build   present
  data directory (FORMAT)       1            1 (1 file)
  catalog snapshot              1            1 (1 file)
  metadata-log entry            1-6          6 (15 entries)
  segment                       1            1 (23 files)
  record batch (metadata log)   1            1 (15 batches)
  record batch (topic data)     1            not read; --scan-batches reads the header of every batch
  index                         1            1 (17 files)
  recovery checkpoint           1            1 (5 files)
  repair intent                 1            none
  read 47 files and 15 batch headers
  result: this build reads every version present
```

It reads only version fields: `FORMAT`; the header of the snapshot and of
every segment, index, checkpoint and `REPAIR` file; the header of every
batch in the metadata log; and the type of every metadata-log entry.
Batches in topic partitions are read only with `--scan-batches`, because
that reads all the data. A file too short to hold a version, or without the
structure's magic, is a note rather than a problem: it is damage, which
`verify` explains.

### info --json

```json
{"schema_version":1,"tool":"rivet-admin info","tool_version":"0.1.0","data_dir":"/var/lib/rivet",
 "locked":true,"compatible":true,
 "formats":[{"structure":"segment","unit":"file","readable":[1],"scanned":true,
             "found":[{"version":1,"count":23,"first_path":"meta/log/00000000000000000021.log",
                       "readable":true}],
             "unreadable":0,"first_unreadable":null}],
 "files_read":47,"batches_read":15,"problems":[],"notes":[]}
```

`formats` always lists the same nine structures in the order of the text
report. For `metadata-log entry` the versions are entry types. `scanned` is
false for topic batches without `--scan-batches`.

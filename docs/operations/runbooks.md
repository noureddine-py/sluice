# Runbooks

Each runbook says how the problem shows itself, what to check, and what to
do. Commands that read the data directory (`rivet-admin verify`, `export`,
`backup`) need `rivetd` stopped, or `--no-lock` for a live read
([rivet-admin.md](rivet-admin.md)). Never edit, move or delete files inside
the data directory by hand unless a runbook says so; startup trusts its
layout.

Signals referred to below: `GET /readyz` (503 with one reason per line when
not ready), `GET /metrics`, the logfmt log, and `rivetd`'s exit code (4 =
startup failure).

## Full disk

**Signs.** Publishes fail with `no_space`; `rivet_append_errors_total`
rises. If a write failed after some of its bytes reached the file and could
not be undone, or an `fdatasync` failed, the partition is failed:
`rivet_topic_failed_partitions` > 0 and `/readyz` reports
`partition <topic>/<p> failed: ...`. If the metadata journal could not be
synced, `/readyz` reports `catalog unavailable: ...` and topic changes and
offset commits fail with `unavailable`.

A write that fails cleanly (nothing reached the file, or the partial bytes
were truncated away) fails only that batch; the partition stays available
and recovers by itself once space is free. A failed partition or catalog
does not: it stays failed until restart (delivery contract §10).

**Do.**

1. Free space on the filesystem *outside* the data directory, or grow it.
2. Reduce what Rivet keeps: lower `retention_bytes` / `retention_ms` on large
   topics (topic configuration update) or delete topics that are no longer
   needed. Retention runs at each maintenance interval and removes whole
   sealed segments only. `rivet_topic_size_bytes` shows where the space is.
3. If any partition or the catalog failed: stop `rivetd`, run
   `rivet-admin verify DATA_DIR`, then start `rivetd`. Recovery truncates the
   torn tail of the interrupted write (a **warning** in the verify output);
   records acknowledged before the failure are kept. The batches whose
   publish returned `storage_failure` have an unknown outcome: they may or may
   not be present after the restart.

## Corrupt segment or failed partition

**Signs.** `/readyz` lists `partition <topic>/<p> failed: <reason>`;
`rivet_topic_failed_partitions` > 0; at startup the log has
`partition_recovery_note` entries. Publishes and fetches on that partition
fail with `partition_unavailable`; other partitions are unaffected.

**Check.** Stop `rivetd`, then:

```sh
rivet-admin verify --json DATA_DIR > verify.json
```

and read the findings for the partition (`topics/<topic id>/<index>/…`):

| Finding | Meaning | Do |
| --- | --- | --- |
| warning `torn tail ... startup truncates N bytes` | an unfinished write at the end of the active segment | nothing; startup truncates it |
| warning `index missing` / `index rejected` / `index passes its checksums but disagrees with the log` | derived data | nothing; startup rebuilds it |
| error `mid-log corruption ... at position P; a valid batch follows` | damage inside the log, not an unfinished write | see below |
| error `sealed segment is damaged` / `header is damaged` | damage in an immutable segment | see below |
| error `segment starts at offset X but the previous one ends at Y` | a segment file is missing | see below |

**Look at the damage first.** A finding names a file and a byte position.
`rivet-admin inspect` shows what is there without changing anything
([rivet-admin.md](rivet-admin.md#inspect)):

```sh
rivet-admin inspect DATA_DIR/topics/<id>/<p>/<segment>.log              # every batch, damaged ranges
rivet-admin inspect --around P DATA_DIR/topics/<id>/<p>/<segment>.log   # the batch or range at byte P
rivet-admin inspect DATA_DIR/topics/<id>/<p>/<segment>.idx              # an index against its segment
rivet-admin inspect DATA_DIR/topics/<id>/<p>/REPAIR                     # a pending repair, step by step
```

Some things to read off the output:

* How many bytes are damaged, and whether valid batches follow them.
* Which offsets the damaged range held: the last offset of the batch
  before it, and the base offset of the batch after it.
* Whether the damage is confined to one batch (a flipped byte: a checksum
  mismatch with the next batch where expected) or runs through a range of
  garbage (zeroed or overwritten blocks).

That tells you what a repair would lose, before `repair` says it, and
whether the device needs replacing.

**Damage in the log itself.** Rivet never discards data in the middle of a
log on its own. The options, in order of preference:

1. Restore the data directory from a backup taken before the damage
   ([backup-and-restore.md](backup-and-restore.md)). Nothing is lost that
   the backup holds.
2. Repair the partition with `rivet-admin repair`
   ([rivet-admin.md](rivet-admin.md#repair)): run it without `--apply` to see
   exactly which offsets would be lost, then, with `rivetd` stopped,
   `rivet-admin repair --apply --quarantine DIR DATA_DIR` with `DIR` on
   another device. The partition keeps its offsets and consumer positions;
   only the records in the damaged bytes are gone, and they are kept in
   `DIR` for analysis. Start `rivetd` and check `/readyz`.
3. Salvage records with `rivet-admin export --topic T --partition P`, which
   writes every record before the damage and stops there; then
   `--from <first offset after the damaged segment>` for the records after
   it. Recreate the topic and republish the exported records; their offsets
   change and consumer positions for the old topic are lost with it. Use
   this when repair reports the partition as unrepairable.

If `/readyz` reports `an interrupted repair is pending`, a `repair --apply`
was stopped part-way: run the same command again to finish it (a plan shows
the quarantine directory it recorded; `rivet-admin inspect .../REPAIR` lists
which steps are done).

Find the cause before reusing the device: check the kernel log and the
device's error counters. Checksums detect damage; they do not prevent it.

## Slow storage

**Signs.** Durable publish latency rises; `rivet_topic_pending_appends` and
`rivet_topic_pending_append_bytes` grow; publishes start failing with
`resource_exhausted` once a partition reaches
`max_pending_appends_per_partition` or `max_pending_bytes_per_partition`.

Three histograms (buckets from 100 µs to 10 s) separate the disk from the
rest:

* `rivet_storage_sync_seconds` times each `fdatasync` that had appended data
  to make durable. A rising p99 here (for example
  `histogram_quantile(0.99, rate(rivet_storage_sync_seconds_bucket[5m]))`)
  is the device.
* `rivet_publish_ack_seconds{level="durable"}` is what an `fsync` publish
  waits inside the server: validation, its turn, the group commit and the
  sync. If it rises while the sync histogram does not, look at CPU and
  queueing instead.
* `rivet_request_seconds{request}` is the dispatcher's time per request
  type. A Fetch includes its long-poll wait, so read it against `max_wait`.

`rivet_storage_syncs_total` grows more slowly than
`rivet_publish_acks_durable_total`, since each sync covers many appends
(group commit). That is expected.

**Check.** Device latency (`iostat -x`, the filesystem's own statistics),
other workloads on the same device, and that `data_dir` is on a local ext4 or
XFS filesystem (network filesystems are unsupported).

**Do.** Fix the device or move the data directory to a faster one (stop,
`rivet-admin backup`, `restore` onto the new device). Raising the pending
limits only lets more memory queue behind the same slow disk. Topics that can
accept losing their last `os_buffered_sync_interval` of acknowledged records
on an OS crash can be recreated with `os-buffered` durability (durability is
fixed per topic at creation).

## High consumer lag

**Signs.** `rivet_consumer_group_lag_records{group,topic}` grows (one series
per group and topic, at most 1000 pairs; series beyond that are counted in
`rivet_metrics_series_overflow_total`).

**Check.** Whether the group's members are running and heartbeating
(`rivet_group_members`), whether a rebalance is repeating (members joining
and leaving), and whether processing per record has slowed.

**Do.** Fix or scale the consumers; members beyond the number of partitions
of the group's topics receive no partitions. Retention does not wait for consumers (delivery
contract §13): if lag reaches the log start, the consumer's next fetch fails
with `offset_out_of_range` and its reset policy decides where it resumes
(`earliest`, `latest`, or an error with `none`). Raise `retention_bytes` /
`retention_ms` while consumers catch up if those records must not be skipped.

## Failed startup

`rivetd` exits with code 4 and prints `rivetd: startup failed: <error>`; the
log has `startup_failed`. By error:

* **`unavailable: <dir>/LOCK is locked by another process (pid N)`.** Another
  `rivetd`, or a `rivet-admin` command, uses the directory. Check process N.
  The lock is an `flock`, released when its holder exits, so there is no stale
  lock to clear; if N no longer exists the directory is free (retry), because
  the pid in the file is only a diagnostic.
* **`unsupported_format: ... has data directory format '...'`.** The directory
  was written by a release with another layout version. Run the release that
  wrote it (see [compatibility.md](compatibility.md)). Never edit `FORMAT`.
* **`not_found: ... is not an initialised data directory`.** `data_dir` points
  at an empty or missing directory and `create_data_dir` is false. Check the
  path; set `create_data_dir = true` only when a new, empty data directory is
  intended.
* **`invalid_argument: ... is not empty and has no FORMAT marker`.** The path
  holds something that is not a Rivet data directory, or an interrupted
  restore target (see below). Rivet refuses to adopt it.
* **`corrupt_data` / `unsupported_format` about the catalog** (`catalog
  snapshot cannot be used`, `metadata log is damaged`, an unknown entry type,
  `metadata log starts at X but the snapshot covers only up to Y`). Run
  `rivet-admin verify DATA_DIR`:
  * an unknown metadata entry type "written by a newer server?" means an
    older binary is reading a newer directory: run the newer release;
  * a damaged snapshot or metadata log cannot be skipped (entries before the
    snapshot may already be compacted away): restore from a backup.

A torn tail in the metadata log is not a startup failure: startup truncates
it, like any other torn tail.

## Slow startup

**Signs.** `rivetd` takes long between `catalog_recovered` and
`partitions_recovered`, and readiness comes late.

**Check.** The `partitions_recovered` log line: `opened`, `from_checkpoint`
(partitions whose active segment was recovered from its recovery
checkpoint) and `active_bytes_scanned` (bytes of active segments read and
checksummed). Sealed segments cost at most one index interval or one batch
each, whichever is larger. An active segment costs the same when its
checkpoint is current (a clean shutdown writes one). After a crash it also
costs everything appended since its last checkpoint: at most
`storage.recovery_checkpoint_bytes` (8 MiB by default) plus one maintenance
interval of appends.

**Do.** If `from_checkpoint` is well below `opened` after a clean shutdown,
look for `rivet_storage_recovery_checkpoint_failures_total` > 0: checkpoints
could not be written (usually a full or failing disk; see above). To bound
the post-crash scan further, lower `storage.recovery_checkpoint_bytes`; each
checkpoint costs two `fsync`s per partition. Startup notes `ignored recovery
checkpoint` or `removed stale recovery checkpoint` are harmless: the segment
is scanned in full that once.

## Throttled clients

**Signs.** Publishes fail with `throttled` ("topic T is over its publish
quota ..." or "principal P is over ..."); rivetctl exits 1 with that
message. Publish or fetch latency rises without the storage signs above.
On `/metrics`:

* `rivet_quota_throttled_total{quota}` rises: publishes refused by a
  principal's or a topic's quota;
* `rivet_quota_delayed_total{request}` and
  `rivet_quota_delay_seconds_total{request}` rise: requests held to stay
  within a quota;
* `rivet_quota_fetch_budget_cut_total` rises: fetches returned less than
  they asked for.

A delayed publish or fetch is the quota working. A publish is refused only
when it would have to wait longer than `quotas.max_publish_delay`. A fetch
is never refused (ADR 0008).

**Check.** Which quota applies:

* the rules in `quotas.policy_file`, where the most specific matching rule
  decides (an exact name, then the longest prefix, then `*`);
* for principals the policy does not name, the defaults
  `quotas.publish_bytes_per_second` and `quotas.fetch_bytes_per_second`.

`rivet_quota_policy_rules` shows how many rules are in force. A
`quota_policy_reload_failed` line in the log means the last edit was
refused and the previous policy still applies.

**Do.** If the limit is right, the client is sending or reading faster
than it was allotted: spread the load over time, or give it its own
principal with its own limit. To change a limit:

1. Edit the policy file. One rule per line:
   `topic telemetry-* publish 50MiB burst 100MiB`, or
   `principal analytics fetch 100MiB`.
2. Send `rivetd` SIGHUP.
3. Check the log for `quota_policy_reloaded rules=N`. Open connections
   get the new limits at once.

Raising `max_publish_delay` turns refusals into longer waits. Keep it, and
`max_fetch_delay`, well below the clients' request timeouts.

## Interrupted restore

**Signs.** A directory named `<target>.restoring-<hex>` exists next to the
intended target, or `<target>` exists but has no `FORMAT` file (and `rivetd`
refuses it: "is not empty and has no FORMAT marker").

Restore writes `FORMAT` last, after everything else is in place and synced,
so a target without `FORMAT` is incomplete, and nothing in it has ever been
served.

**Do.** Remove `<target>.restoring-*` and, if it has no `FORMAT`, `<target>`;
then run `rivet-admin restore` again. The backup itself is only read by
restore and is unaffected; `rivet-admin backup --verify` confirms it.

An interrupted *backup* leaves a destination without `MANIFEST`; remove it and
take the backup again.

## Expired credentials

**Signs.** A client cannot connect. The SDK reports `unauthenticated`
"credential expired", and `rivetctl` exits 5 with that message. `rivetd`
logs `authentication_failed` with `reason="credential expired"` and the
peer; the credential is never logged. Sessions that authenticated before
the expiry keep working until they close, so the failures appear as
clients reconnect.

**Check.** The principal's `expires_at` in `security.credentials_file`
(UTC, RFC 3339).

**Do.** Each principal has exactly one token.

1. Run `rivetd --generate-credential NAME`. It prints the token once, on
   standard output, then its credentials-file entry.
2. Replace the principal's `token_sha256`, and its `expires_at` (or remove
   it), in the credentials file.
3. Send `rivetd` SIGHUP and look for `security_reloaded` in the log. On
   `security_reload_failed` nothing changed: fix the file and send SIGHUP
   again.
4. Give the client the new token. `rivetctl` reads it from `--token-file`
   or `RIVET_TOKEN`.

Between steps 3 and 4, a client that reconnects is refused. To rotate
without that gap:

1. Add a second principal with the same grants in the ACL file, and with
   the new token.
2. Move the clients over to it.
3. Remove the old principal from both files, then send SIGHUP.

Never put a token in a command line or a log; the credentials file holds
only digests (`docs/security/threat-model.md` §5).

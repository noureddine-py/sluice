# rivetctl

`rivetctl` is the command-line client for a running `rivetd`. It is built on
the client SDK, so it shares the SDK's guarantees: TLS with verified
certificates, deadlines on everything, and an idempotent publisher.
`rivet-admin` (`rivet-admin.md`) is the offline tool for data directories;
`rivetctl` never touches files of the server.

```text
rivetctl [OPTIONS] COMMAND [ARGUMENTS]
```

`rivetctl --help` lists everything; `rivetctl COMMAND --help` shows a
command's options and examples.

## Conventions

* **Streams.** Results go to standard output. Diagnostics, warnings and
  errors go to standard error, so `rivetctl consume orders > out.txt`
  captures records and nothing else.
* **Exit codes** are stable; scripts may rely on them:

  | Code | Meaning |
  | --- | --- |
  | 0 | Success. |
  | 1 | The server refused the request: unknown topic, invalid value, already exists, a group that does not exist, `status` of a server that is not ready. |
  | 2 | Usage error: unknown command or option, malformed value, missing argument, or a destructive command without `--yes`. Nothing was sent. |
  | 3 | Cannot reach the server: connection refused, unreachable host, a TLS handshake or protocol failure. Also when `--timeout` passes while retrying a server that refused the earlier attempts. |
  | 4 | Timed out: `--timeout` passed before an answer (including a server that accepts the connection but does not complete the handshake), or before the request could be sent. |
  | 5 | Not authenticated (missing or rejected token, untrusted TLS certificate) or not permitted by the ACL. |
  | 6 | Outcome unknown: the request was sent but no answer arrived, so it may or may not have been applied. Check before retrying. |

* **Machine-readable output.** `--json` prints one JSON document per
  command (`consume`: one JSON object per line), and errors as
  `{"error": {"code": ..., "message": ..., "exit_code": ...}}` on standard
  error. In JSON mode nothing else is written to standard error. The shapes
  below only ever gain fields. Keys, values, headers and names are bytes:
  JSON output escapes every byte outside printable ASCII as `\u00XX`, text
  output as `\xHH`.
* **Destructive commands** (`topic delete`, `group reset`) do nothing
  without `--yes`.
* **Credentials.** A token is read from `--token-file PATH` (its first
  line) or the `RIVET_TOKEN` environment variable. `--token` is refused: a
  token on the command line is visible to other users of the machine.
  Tokens never appear in output or in error messages. Tokens are created
  with `rivetd`'s credential tooling, not with `rivetctl`.
* **Deadlines.** `--timeout` (default `10s`) bounds connecting and every
  request; a timeout names the server and the operation.
* **Terminology** follows the delivery contract: a topic has partitions; an
  offset is a record's position; a group's committed position is the next
  offset it will read; lag is the high watermark minus that position.

## Options for every command

| Option | Meaning |
| --- | --- |
| `--server HOST:PORT` | The server; default `$RIVET_SERVER`, else `127.0.0.1:7480`. IPv6 as `[::1]:7480`. |
| `--timeout DURATION` | Bound on connecting and on each request: `500ms`, `5s`, `2m`, ... Default `10s`. |
| `--token-file PATH` | Authenticate with the token in PATH; default `$RIVET_TOKEN`. |
| `--tls` | Connect with TLS. Implied by the next two. |
| `--ca-file PATH` | Trust the CAs in PATH (PEM); default the system store. |
| `--server-name NAME` | The name the server's certificate must match; default the host. |
| `--json` | Machine-readable output. |

Sizes take `B`, `KiB`, `MiB`, `GiB` and durations `ms`, `s`, `m`, `h`, `d`,
as in the `rivetd` configuration.

## Commands

| Command | What it does |
| --- | --- |
| `status` | The server's version, incarnation, uptime and readiness. Exits 1 when not ready. |
| `topic create NAME [--partitions N] [--durability fsync\|os-buffered] [--retention DURATION\|unlimited] [--retention-bytes SIZE\|unlimited] [--segment-bytes SIZE] [--segment-age DURATION] [--max-batch-bytes SIZE]` | Creates a topic; omitted settings take the server's defaults. |
| `topic describe NAME` | Settings and, per partition, log start offset, high watermark, state and size. |
| `topic list [--prefix PREFIX]` | All topics (paging through the server's answers). |
| `topic alter NAME [--retention ...] [--retention-bytes ...] [--segment-age ...] [--max-batch-bytes ...]` | Changes the mutable settings. Durability, segment size and partition count are fixed. |
| `topic delete NAME --yes` | Deletes the topic and all its records. |
| `publish TOPIC [VALUE...] [--key KEY] [--partition N] [--header NAME=VALUE]...` | One record per VALUE, or per line of standard input when no VALUE is given. Prints where each record was stored. |
| `consume TOPIC [--from POSITION] [--partition N] [--max N] [--wait DURATION] [--group GROUP]` | Prints records up to the end of each partition as it was at the start, then stops; `--wait` keeps reading new records for that long. |
| `group describe GROUP` | Generation, members with their leases and assignment, and every assigned or committed partition with its committed position, high watermark and lag. |
| `group reset GROUP --topic TOPIC --to POSITION [--partition N] --yes` | Sets the group's committed positions. Accepted only while the group has no members. |

A POSITION is `earliest`, `latest`, `offset:N` (or just `N`) or `time:T`,
where T is milliseconds since the Unix epoch or `YYYY-MM-DDTHH:MM:SSZ`; a
time resolves to the first record at or after it, or to the end of the
partition when there is none.

`consume --group GROUP` reads as a member of the group, from its committed
positions (`--from earliest|latest` applies to partitions with none), and
commits exactly the records it printed before leaving the group, so the
next run continues where this one stopped. `--from offset:N` and `time:T`
apply only without `--group`; use `group reset` to move a group.

`publish` is idempotent: a batch whose acknowledgement is lost with the
connection is sent again and stored once. A record that still fails is
reported, and the command exits with that failure's code after printing the
records that were stored.

## JSON shapes

| Command | Document |
| --- | --- |
| `status` | `{"server", "server_version", "incarnation", "uptime_ms", "ready", "not_ready_reasons": []}` |
| `topic create`, `describe`, `alter` | `{"name", "topic_id", "config": {"durability", "retention_ms", "retention_bytes", "segment_bytes", "segment_ms", "max_batch_bytes"}, "partitions": [{"partition", "log_start_offset", "high_watermark", "state", "size_bytes"}]}`; -1 means unlimited |
| `topic list` | `{"topics": [{"name", "topic_id", "partitions"}]}` |
| `topic delete` | `{"deleted": NAME}` |
| `publish` | `{"topic", "records": [{"partition", "offset", "ack_level"}]}` |
| `consume` | one line per record: `{"topic", "partition", "offset", "timestamp_ms", "key" (or null), "headers": [{"name", "value"}], "value"}` |
| `group describe` | `{"group", "generation", "members": [{"member_id", "lease_remaining_ms", "topics", "assignment": [{"topic", "partition"}]}], "positions": [{"topic", "partition", "committed" (or null), "metadata", "high_watermark", "lag" (or null)}]}` |
| `group reset` | `{"group", "positions": [{"topic", "partition", "offset"}]}` |

## Examples

```sh
export RIVET_SERVER=db1.internal:7480
rivetctl --ca-file /etc/rivet/ca.pem --token-file ~/.rivet/token status

rivetctl topic create orders --partitions 6 --retention 30d
rivetctl publish orders --key customer-7 < events.jsonl
rivetctl --json consume orders --partition 2 --from time:2026-11-15T08:00:00Z --max 100

rivetctl consume orders --group auditors --wait 30s
rivetctl group describe auditors
rivetctl group reset auditors --topic orders --to earliest --yes
```

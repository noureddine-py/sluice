# Contributions

Rivet is being built by AI agents (Noureddine Mermoune, by Noureddine Mermoune) working in
three engineering roles. No human has authored code in this repository so
far. This page records who did what; the git history is the detailed record.

## How attribution works here

* **Git author.** Every commit is authored under the repository owner's
  configured git identity, which is the placeholder `Your Name
  <your@email.com>`. The owner chose to keep it. It identifies no person and
  must not be read as a human contributor.
* **Role.** Every commit carries a `Rivet-Role:` trailer naming the role that
  did the work, and a `Co-Authored-By: Noureddine Mermoune` trailer.
* **Agents and sessions.** Each role is a workstream executed by one or more
  separate agent sessions. Sessions are real, independent executions with
  their own context and their own git worktree; they are not simulated by
  one assistant switching hats. Work in a worktree reaches `main` by rebase
  after review by the coordinator (Hassan), who verifies that every
  rebased commit builds and passes its tests on its own.
* **Counting.** `tools/audit/rivet_audit.py` counts commits by trailer and
  lists git identities verbatim; see `docs/development/audit.md`.

## Roles and what each has done

### Hassan: architecture, persistence and integration (coordinator)

One session (the coordinating session). Product scope and contracts
(`docs/contracts/` except the wire protocol), the error model and base
primitives, the filesystem seam, the record batch format, segments, indexes,
recovery and retention, the partition log, the metadata catalog (metadata
log, snapshots, topic lifecycle, group commit for offset commits), the
consumer-group coordinator, the broker (partition workers with group commit,
append ordering, long polling, deduplication, metrics), zstd batch
compression in the record format, configuration, logging, metrics and the
operational HTTP endpoint, the daemon assembly and `rivetd`, explicit
partition repair with declared offset gaps (`rivet-admin repair`, ADR 0006),
the broker's capture for online backup, recovery checkpoints for active
segments (ADR 0007), per-topic and fetch quotas from an operator policy
file (ADR 0008), architecture documents and ADRs, and integration of
the other roles' branches: rebasing them and building and testing every
rebased commit on its own before `main` moves. Fixed the defects the other
roles' reviews and campaigns found in this code (see below).

### Midat: networking, protocol, SDK and access control

Two sessions so far:

* **Session A** (protocol, server and security, finished): the
  wire-protocol specification, frame layer, incremental decoder, Hello
  negotiation, every message body codec, the network server (sessions,
  dispatch, limits, pipelined publishes, orderly shutdown), then security:
  tokens and credential files, ACL authorisation, TLS in the server,
  per-principal quotas, InitProducer, the daemon's security settings with
  SIGHUP reload, and the threat model.
* **Session B** (SDK and CLI), started while session A worked on security:
  the thread-safe client with deadlines and pipelining, the batching
  producer and its idempotent mode, the consumer-group member, TLS with
  certificate and host name verification, the installable package and
  examples, DescribeGroup and AlterTopicConfig end to end, and `rivetctl`.
  Still active.

### Noureddine Mermoune: reliability, tooling and verification

One session so far: the GitHub Actions CI matrix, the cloc-based source and
history audit, format and clang-tidy scripts, coverage reporting, the
fault-injecting filesystem, crash and fault campaigns for storage and the
catalog, fuzz targets with generated seed corpora, the nightly workflow
with an ASan soak of `rivetd` under SIGKILL, the operational tooling
(`rivet-admin` verify, export, backup with a SHA-256 manifest, and restore,
with the backup guide and runbooks), the process-level acceptance tests
that drive `rivetd` through the SDK, and `rivet-bench` with its methodology
and the first measured results.

## Reviews that changed the code

Reviews in this project inspect code and evidence; these are the findings
that led to changes, with the commits that addressed them.

| Found by | Finding | Fixed in |
| --- | --- | --- |
| Noureddine Mermoune (CI dry run) | `Result` accessors dereferenced a possibly-null `get_if` at `-O2` with `_FORTIFY_SOURCE=3`; release and tsan builds failed | `a1e99da` |
| Noureddine Mermoune (crash campaign) | Recovery exposed unsynced fsync-mode records after a restart | `94be3fb` |
| Noureddine Mermoune (crash campaign) | An interrupted first-time initialisation bricked the data directory | `faa8113` |
| Noureddine Mermoune (campaign review) | A failed retention unlink could move the log start backwards after restart | `34f6225` |
| Midat (shuffled repeats) | A cancelled long-poll fetch could throw and leave a waiter registered | `c77fe95` |
| Midat (server review) | Concurrent publishes could reach the append out of order | `525e77a` |
| Midat (protocol review) | Fetch budget rule referred to a server-wide frame size instead of the client's advertised limit | `4c63a16` |
| Hassan (integration review) | Six clang-tidy findings across storage, consumer and the frame decoder | `b7f9edd` |
| Noureddine Mermoune's fuzz target (first hosted libFuzzer run) | A topic id of `UINT64_MAX` wrapped the catalog's id counter | `ceee3c6` |
| Noureddine Mermoune (verify development) | A stored index that passed its checksums but disagreed with the log failed the partition instead of being rebuilt | `59950ce` |
| Noureddine Mermoune (operations) | Read-only tools had to take the writing exclusive lock | `929538b` |
| Midat (SDK failure tests, repeated) | `Server::stop()` could wait for an already-closed session until its 10-minute idle deadline, about once in 50 runs | `bae840b` |
| Hassan (repair tests) | A read inside an offset gap that ends the log failed with `offset_out_of_range`, and a long-poll there spun until its deadline instead of parking | `2d9889a` |
| Midat (`tools/tidy.sh` on `main`) | Unchecked optional access and an unused declaration in the repair code | `1fe80d9` |
| Hassan (integration, loaded machine) | The publish-quota test had 100 ms margins and failed 3 runs in 10 under load | `75fbdf0` |
| Noureddine Mermoune (a local run's failure) | Tests damaged files by writing a constant byte, which already held that value about once in 256 runs, so the damage vanished | `05aea32` |
| Hassan (integration, running the README quickstart) | The README pointed at the wrong HTTP port (7401, not 7481), and `rivetd` logged `server_listening` twice | `48c646f`, `b1eba79` |
| Hassan (integration, per-commit verification) | A refused connection could be reported as "timed out resolving the server address" when the connect deadline cut off the last retry, about 2 % of runs; while fixing it Midat found that a deadline passing just after a resolve completed was ignored altogether | `fbc3262` (Midat) |
| Hassan (quota design) | Publish quota was charged before authorization, so denied publishes spent quota; with per-topic buckets that would have let any principal throttle a topic's legitimate publishers | `a1451e4` |

## Human contributors

None. If an external requirement asks for multiple human contributors, it is
not met by this repository: three roles executed by AI agents are not three
humans.

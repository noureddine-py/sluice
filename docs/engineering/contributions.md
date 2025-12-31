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
append ordering, long polling, deduplication, metrics), configuration,
logging, metrics and the operational HTTP endpoint, the daemon assembly and
`rivetd`, architecture documents and ADRs, and integration of the other
roles' branches. Fixed the defects the other roles' reviews and campaigns
found in this code (see below).

### Midat: networking, protocol, SDK and access control

Two sessions so far:

* **Session A** (protocol and server): the wire-protocol specification, frame
  layer, incremental decoder, Hello negotiation, every message body codec,
  the network server (sessions, dispatch, limits, orderly shutdown). Now
  working on security (authentication, authorisation, TLS, quotas).
* **Session B** (SDK), started while session A works on security: the
  client library, packaging and examples. In progress.

### Noureddine Mermoune: reliability, tooling and verification

One session so far: the GitHub Actions CI matrix, the cloc-based source and
history audit, format and clang-tidy scripts, coverage reporting, the
fault-injecting filesystem, crash and fault campaigns for storage and the
catalog, fuzz targets with generated seed corpora, the nightly workflow, and
the operational tooling: `rivet-admin` verify, export, backup (SHA-256
manifest) and restore, with the backup guide and runbooks.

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

## Human contributors

None. If an external requirement asks for multiple human contributors, it is
not met by this repository: three roles executed by AI agents are not three
humans.

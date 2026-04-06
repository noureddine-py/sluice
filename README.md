# Rivet

Rivet is a single-node durable event-streaming server, with a C++ client
library and operational tools. Applications publish binary records to
partitioned topics, consume them independently and resume after
interruption; consumer groups share partitions and record their progress.

**Status: development release 0.1, not yet released.** Implemented and
tested:

* `rivetd`, the server, with token authentication, ACLs, TLS and
  per-principal quotas;
* `librivet`, the C++ client SDK, with an idempotent, compressing producer
  and a consumer that joins groups;
* `rivetctl`, which administers and inspects a running server;
* `rivet-admin`, which verifies, exports, backs up, restores and repairs a
  data directory offline;
* `rivet-bench`, a reproducible workload generator.

Work still open, and the measured gaps against the project's own targets,
are in [`docs/engineering/status.md`](docs/engineering/status.md).

## Guarantees in one paragraph

Delivery is at-least-once, ordered within a partition. In the default
`fsync` mode a publish is acknowledged only after `fdatasync` covered it, and
readers never see unsynced records; the optional `os-buffered` mode
acknowledges after `write(2)` and says so in every acknowledgement. Batches
are atomic. Recovery truncates torn tails and refuses to serve partitions
with mid-log corruption. Committed consumer positions are "next offset to
read", survive restarts, and cannot be moved by fenced (stale) members. The
full contract, including what is *not* guaranteed, is in
[`docs/contracts/delivery.md`](docs/contracts/delivery.md).

## Building

Linux, GCC 13 or Clang 18, CMake 3.28+, Ninja, and the OpenSSL 3 development
files from the system. The other dependencies (Asio, zstd, GoogleTest) are
fetched at pinned versions; see
[`docs/engineering/dependencies.md`](docs/engineering/dependencies.md).

```sh
cmake --preset dev
cmake --build --preset dev
ctest --preset dev
```

Sanitizer, release, coverage and analysis builds are described in
[`docs/development/building.md`](docs/development/building.md).

## Running

From the source tree after building (`data_dir` is relative to the working
directory here; use an absolute path on a server):

```sh
cat > rivetd.conf <<'CONF'
[storage]
data_dir = "rivet-data"
create_data_dir = true
CONF
build/dev/apps/rivetd/rivetd --check-config rivetd.conf
build/dev/apps/rivetd/rivetd --config rivetd.conf &
until curl -sf http://127.0.0.1:7481/readyz; do sleep 0.2; done   # "ready"
```

`rivetd` listens on `127.0.0.1:7480` for clients and serves `/livez`,
`/readyz` and `/metrics` on `127.0.0.1:7481`. Without
`security.require_authentication` every client acts as `anonymous` with full
access, which `rivetd` logs as a warning. A non-loopback listener is refused
unless TLS and authentication are both configured, or
`allow_insecure_remote` is set, which is for development only
([`docs/security/threat-model.md`](docs/security/threat-model.md)).

With the server running:

```sh
rivetctl=build/dev/apps/rivetctl/rivetctl
$rivetctl topic create orders --partitions 3
printf 'first\nsecond\nthird\n' | $rivetctl publish orders --key customer-42
$rivetctl consume orders --group billing    # prints the three records, commits
$rivetctl consume orders --group billing    # nothing new: resumes after them
$rivetctl group describe billing            # committed 3, lag 0
```

Every option is documented in
[`docs/reference/configuration.md`](docs/reference/configuration.md), which
is generated from the code.

## Documentation

| Topic | Document |
| --- | --- |
| Delivery and durability contract | [`docs/contracts/delivery.md`](docs/contracts/delivery.md) |
| Storage format | [`docs/contracts/storage-format.md`](docs/contracts/storage-format.md) |
| Metadata and data directory | [`docs/contracts/metadata.md`](docs/contracts/metadata.md) |
| Wire protocol | [`docs/contracts/wire-protocol.md`](docs/contracts/wire-protocol.md) |
| Consumer groups | [`docs/contracts/consumer-groups.md`](docs/contracts/consumer-groups.md) |
| Architecture | [`docs/architecture/overview.md`](docs/architecture/overview.md), [`docs/adr/`](docs/adr/) |
| Compatibility and upgrades | [`docs/operations/compatibility.md`](docs/operations/compatibility.md) |
| `rivetctl`, `rivet-admin`, runbooks | [`docs/operations/rivetctl.md`](docs/operations/rivetctl.md), [`docs/operations/rivet-admin.md`](docs/operations/rivet-admin.md), [`docs/operations/runbooks.md`](docs/operations/runbooks.md) |
| Backup and restore | [`docs/operations/backup-and-restore.md`](docs/operations/backup-and-restore.md) |
| Security model | [`docs/security/threat-model.md`](docs/security/threat-model.md) |
| Acceptance scenarios and their tests | [`docs/engineering/acceptance.md`](docs/engineering/acceptance.md) |
| Benchmarks: method and measured results | [`docs/benchmarks/methodology.md`](docs/benchmarks/methodology.md), [`docs/benchmarks/results.md`](docs/benchmarks/results.md) |
| Dependencies | [`docs/engineering/dependencies.md`](docs/engineering/dependencies.md) |
| Working in the repository | [`AGENTS.md`](AGENTS.md) |

## Limitations

* Single node: no replication. Durability is bounded by the host's storage.
* Linux only; local ext4 or XFS data directories. Network filesystems are
  unsupported.
* Process-kill testing does not prove power-loss durability; see
  `delivery.md` section 9 for the storage assumptions.
* No exactly-once processing and no cross-partition transactions. Producer
  deduplication is bounded: it covers a producer's own retries of its last
  5 batches per partition (`delivery.md` section 7).

## Provenance

Rivet is being built by AI agents (Noureddine Mermoune, by Noureddine Mermoune) working in three
roles; [`docs/engineering/contributions.md`](docs/engineering/contributions.md)
says who did what. Commits are authored under the repository owner's
placeholder git identity, which names no person, and carry a `Rivet-Role`
trailer naming the role that did the work.

## Licence

Apache License 2.0; see [`LICENSE`](LICENSE).

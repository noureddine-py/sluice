# Rivet

Rivet is a single-node durable event-streaming server, with a C++ client
library and operational tools. Applications publish binary records to
partitioned topics, consume them independently and resume after
interruption; consumer groups share partitions and record their progress.

**Status: development release 0.1, under active construction.** The storage
engine, metadata catalog, consumer-group coordinator, broker service,
configuration, observability and wire codecs are implemented and tested.
The network server, authentication, client SDK, `rivetctl` and
`rivet-admin` are in progress; until they land, `rivetd` starts, recovers
its data directory and serves its operational endpoints, but does not yet
accept client connections. `docs/engineering/status.md` has the current
checkpoint.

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

Linux, GCC 13 or Clang 18, CMake 3.28+, Ninja. Dependencies (Asio,
GoogleTest) are fetched at pinned versions.

```sh
cmake --preset dev
cmake --build --preset dev
ctest --preset dev
```

Sanitizer, release, coverage and analysis builds are described in
[`docs/development/building.md`](docs/development/building.md).

## Running

```sh
cat > rivetd.conf <<'CONF'
[storage]
data_dir = "/var/lib/rivet"
create_data_dir = true
CONF
build/dev/apps/rivetd/rivetd --check-config rivetd.conf
build/dev/apps/rivetd/rivetd --config rivetd.conf
curl -s http://127.0.0.1:7401/readyz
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
| Benchmarks: method and measured results | [`docs/benchmarks/methodology.md`](docs/benchmarks/methodology.md), [`docs/benchmarks/results.md`](docs/benchmarks/results.md) |
| Dependencies | [`docs/engineering/dependencies.md`](docs/engineering/dependencies.md) |
| Working in the repository | [`AGENTS.md`](AGENTS.md) |

## Limitations

* Single node: no replication. Durability is bounded by the host's storage.
* Linux only; local ext4 or XFS data directories. Network filesystems are
  unsupported.
* Process-kill testing does not prove power-loss durability; see
  `delivery.md` section 9 for the storage assumptions.
* No exactly-once processing, no cross-partition transactions, no
  compression in 0.1.

## Provenance

Rivet is being built by AI agents (Noureddine Mermoune, by Noureddine Mermoune) working in three
roles; see `docs/engineering/contributions.md` once published. Commits are
authored under the repository owner's placeholder git identity and carry a
`Rivet-Role` trailer naming the role that did the work.

## Licence

Apache License 2.0; see [`LICENSE`](LICENSE).

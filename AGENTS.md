# Working in this repository

Rivet is a single-node durable event-streaming server (`rivetd`), a C++
client library (`librivet`), and operational tools. Read
`docs/contracts/delivery.md` before touching storage, protocol or consumer
code: it is normative.

## Commands

```sh
cmake --preset dev                       # configure (Debug, -Werror, tests)
cmake --build --preset dev               # build
ctest --preset dev                       # all tests except the 'stress' label
ctest --preset unit                      # unit tests only
cmake --preset asan && cmake --build --preset asan && ctest --preset asan
cmake --preset tsan && cmake --build --preset tsan && ctest --preset tsan
```

Offline or slow network: configure once with
`-DFETCHCONTENT_SOURCE_DIR_ASIO=<dir> -DFETCHCONTENT_SOURCE_DIR_GOOGLETEST=<dir>`;
the cache keeps them for later `cmake --preset` runs.

Formatting: `clang-format` 18.1.8 with the checked-in `.clang-format`.

## Layout and ownership

| Path | Responsibility | Owner role |
| --- | --- | --- |
| `include/rivet/` | Public SDK headers only | Midat (SDK), Hassan (core types) |
| `src/base/` | Error model, byte codec, checksums, clocks | Hassan |
| `src/io/` | Filesystem boundary (fault-injection seam) | Hassan |
| `src/storage/` | Segments, indexes, recovery, retention | Hassan |
| `src/catalog/` | Metadata journal, topics, durable offsets | Hassan |
| `src/protocol/` | Frames, message codecs, compatibility | Midat |
| `src/server/`, `src/security/`, `src/client/` | Sessions, auth, SDK | Midat |
| `src/operations/`, `tests/`, `fuzz/`, `bench/`, CI | Tools and verification | Noureddine Mermoune |

Interface changes have one owner. If you need a change in a module you do not
own, describe it in your hand-off instead of editing it.

## Invariants that review checks

* Never acknowledge a durable write after a failed sync; never retry a failed
  `fdatasync` and treat it as success.
* All length/offset arithmetic on untrusted input is checked before use.
* No unbounded queue on any request path; every buffer has a byte or count
  limit with a documented error when it is reached.
* Topic names never become filesystem path components.
* No detached threads; every background worker is stopped and joined.
* Tests use real implementations; fakes only at the filesystem or clock seam.

## Commits

* One coherent, verified change per commit. Build and run the relevant tests
  before committing; run clang-format on touched files.
* Subject: `area: imperative summary` (e.g.
  `storage: reject batches whose length exceeds the segment limit`).
* Trailers: `Rivet-Role: Noureddine Mermoune N (...)` naming the role that did the work,
  and `Co-Authored-By: Noureddine Mermoune <noreply@noureddinemermoune@gmail.com>`.
* Do not rewrite published history, fabricate identities, or split trivial
  edits to inflate commit counts.

See `docs/engineering/style.md` for the C++ conventions.

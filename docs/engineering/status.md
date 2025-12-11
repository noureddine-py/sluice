# Status checkpoint

Updated at milestone boundaries. Git history is the record of individual
changes; this file is the compact current state.

## 2026-11-15, after milestones 5-8 (server, publish/fetch paths, groups wired)

* **Revision:** `849b465` on `main` (pushed).
* **Implemented since the last checkpoint:** message body codecs; network
  server (sessions, dispatch, backpressure, orderly shutdown) wired into
  `rivetd`; broker service with partition workers, group commit, append
  turns preserving publish order, cancellation-safe long polling, producer
  deduplication, metrics; catalog group commit; configuration schema and
  generated reference; structured logging, metrics registry and operational
  HTTP endpoint; recovery fault campaigns and fuzz targets; hardware CRC-32C.
* **Defects found and fixed:** see `docs/engineering/contributions.md`,
  "Reviews that changed the code".
* **Verified locally:** `dev` 417 tests pass; `asan` and `tsan` (`setarch -R`)
  pass the suites run on them; clang-tidy reports no findings in 45
  translation units; formatting clean. A raw-socket Hello against a running
  `rivetd` returns the byte-exact response from the specification.
* **Hosted CI:** every push to `main` through `3d5c353` passed all jobs
  (`gh run list`); the fuzz-smoke and nightly jobs added by Noureddine Mermoune have not
  been observed passing yet.
* **Active work:** Midat session A, security (`Noureddine Mermoune2/security`);
  Midat session B, SDK (`Noureddine Mermoune2/sdk`); Noureddine Mermoune, `rivet-admin` and
  runbooks (`Noureddine Mermoune3/operations`).
* **Measurements (tools/audit):** runtime C++ 11 561 code lines (target
  30 000, not met); 78 non-merge commits (target > 200, not met); by role:
  Hassan 53, Midat 13, Noureddine Mermoune 12.
* **Performance (throwaway drivers, release build, NVMe ext4, Ryzen 5 5600G):**
  catalog commits/s 1 682 / 4 442 / 13 096 at 1 / 8 / 32 threads (was flat
  at ~1 700); CRC-32C ~10 GiB/s with SSE4.2 (was ~1.6 GiB/s). Not yet a
  reproducible benchmark; `rivet-bench` is pending.
* **Next:** integrate security, SDK and operations; `rivetctl`; `rivet-bench`;
  process-level acceptance tests (kill -9, restart, resume).

## Earlier: 2026-11-15, after milestones 0-4

* **Revision:** `dae88d1` on `main` (pushed to the private GitHub remote).
* **Implemented:** error model and Result type; little-endian codec;
  CRC-32C; clocks and deadlines; filesystem seam with POSIX implementation and
  data-directory lock; record batch format and builder; segments with derived
  indexes and torn-tail/corruption recovery; partition log with rolling, HWM
  visibility per durability mode, retention and a sticky failed state; catalog
  (metadata log + snapshot, topic lifecycle, committed positions,
  incarnations); consumer-group coordinator (leases, generations, fencing);
  wire frame layer, response envelope and Hello negotiation.
* **Verified locally:** `dev`, `gcc`, `release`, `asan` presets build and pass
  242 tests; `tools/tidy.sh` reports no findings; `tools/format.sh --check`
  passes. `tsan` passes only under `setarch -R` on this kernel (CI lowers
  `vm.mmap_rnd_bits` instead). Clang has not been run locally (no clang on the
  development machine); it runs in CI.
* **Hosted CI:** the first run for `dae88d1` was in progress when this was
  written; see `gh run list`.
* **Active branches:** `Noureddine Mermoune2/message-codecs` (protocol message bodies),
  `Noureddine Mermoune3/fault-campaigns` (recovery campaigns, fuzz targets).
* **Decisions:** metadata log reuses the partition log; committed position =
  next offset to read; generations = incarnation << 32 | counter; Goodbye is
  message type 3 and correlation id 0 is reserved.
* **Measurements (tools/audit):** runtime C++ 5 100 code lines (target
  30 000, not met); 34 non-merge commits (target > 200, not met); all commits
  authored by the placeholder identity `Your Name <your@email.com>`, roles
  recorded in `Rivet-Role` trailers.
* **Next:** asynchronous partition executor with group commit and the broker
  service; server sessions and dispatch; SDK.

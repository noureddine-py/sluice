# Status checkpoint

Updated at milestone boundaries. Git history is the record of individual
changes; this file is the compact current state.

## 2026-11-15, after milestones 0-4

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

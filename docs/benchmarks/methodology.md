# Benchmark methodology

`rivet-bench` (`bench/`) measures one `rivetd` from the outside, through the
client SDK, the way an application would load it. This page says what each
workload measures, how, and what the numbers do not mean. The measurements
taken with it are in [results.md](results.md).

A result describes one build on one machine under one workload. Use it to
compare commits or settings on the same machine, or to find where time
goes. It is not a capacity figure for production hardware.

## Running it

```sh
cmake --preset release            # RelWithDebInfo: -O2 -g -DNDEBUG
cmake --build --preset release --target rivet-bench
build/release/bench/rivet-bench publish --json publish.json
bench/suite.sh build/release results/   # everything in results.md, about 20 minutes
```

```text
rivet-bench WORKLOAD [options]
workloads: publish fetch e2e slow-consumer retention recovery
target:    --server HOST:PORT [--server-pid PID --metrics-port PORT]
           or, by default, a rivetd it starts itself (--rivetd PATH,
           --data-dir DIR, --keep-data)
timing:    --warmup S (2) --duration S (10) --repetitions N (3) --seed N (1)
output:    --json FILE; a summary always goes to stdout
```

`rivet-bench --help` lists every workload's options. An option the chosen
workload does not use is an error, not silently ignored. The exit status is
0 on success, 1 if the workload or the server failed, and 2 for a usage
error.

**The server.** By default `rivet-bench` starts `rivetd` (the one built
with it) on a new data directory under `$TMPDIR` (or `/tmp`). The
configuration is the defaults, with loopback listeners on ports chosen by
the kernel and `log.level = warn`. `rivet-bench` waits for the file that
`rivetd --ready-file` writes and removes the directory afterwards. At the
end it stops `rivetd` with SIGTERM, and **fails the run if `rivetd` does
not exit with status 0**. That is how the nightly ASan soak turns a server
sanitizer report into a failure. With `--server`, `rivet-bench` uses a
running server instead. It samples that server's memory and CPU only when
given `--server-pid`, and its metrics only when given `--metrics-port`. It
records storage details only when `--data-dir` names the server's
directory.

## What every run records

The JSON document (`schema_version` 1) holds everything needed to
interpret and repeat the run:

| Field | Contents |
| --- | --- |
| `command_line`, `started_utc`, `finished_utc` | The exact invocation and when it ran |
| `environment.build` | Source commit, taken at build time, and whether the tree had uncommitted changes (`commit_dirty`); build type; compiler; C++ flags; sanitizer |
| `environment.machine` | CPU model, logical CPUs, CPU frequency governor, total memory, kernel, OS; at the start, the 1/5/15-minute load averages and the kernel's pressure stall information for CPU, memory and I/O (`/proc/pressure/*`, the "some" line). The same two readings at the end are top-level `load_average_at_end` and `pressure_at_end` |
| `environment.storage` | The data directory, its filesystem (from `statfs`), the device (from `/proc/self/mountinfo`), and the device model and `rotational` flag from `/sys/block` |
| `timing` | Warm-up and measurement seconds, repetitions, seed |
| `results[]` | One object per case: its `parameters`, one entry per repetition, and a `summary` across repetitions |

**Contention.** The load averages show whether other work shared the
machine during the run. The pressure figures show whether tasks actually
waited: `avg60` is the percentage of the last minute in which at least one
task was stalled on that resource. On an idle machine CPU and memory
pressure are near 0. A run with CPU pressure in the tens of percent, or
any memory pressure, measured the machine's contention as much as Rivet.
That matters most on a developer desktop.

**The summary.** The stdout summary is one line per case. Summaries and
JSON are both written only when the run succeeds.

## Measurement windows and repetitions

Each repetition runs a **warm-up**, with load applied and results discarded,
then a **measurement window** of `--duration` seconds. In a closed-loop
workload a request counts if it was both issued and completed inside the
window. Open-loop counting is described under load models below.

Throughput is records (or payload bytes) per second of window. Each
repetition is reported separately, and across repetitions the `summary`
gives the mean, the sample standard deviation, the minimum and the maximum.
A large standard deviation relative to the mean, or a minimum far below it,
means the machine was not steady: rerun before trusting the mean.

Each publish case, and each fetch, e2e, slow-consumer and retention run,
creates a fresh topic, so cases do not share segments. Each repetition then runs on the same topic, so later repetitions
append to a longer log.

## Load models

**Closed loop** (`--model closed`, the default for publish; always for
fetch). Each worker (connection × in-flight slot) issues its next request
as soon as its previous one completes. Throughput is what the server sustains
at that concurrency. Latency is the service time seen at that concurrency,
and it understates what users would see under an arrival rate the server
cannot keep up with. When the server stalls, a closed loop stops sending,
so the stall shows as one slow request rather than as every request that
would have arrived meanwhile. This is **coordinated omission**: the load
generator coordinates with the system it measures. Closed-loop percentiles
are therefore service times, not response times under load.

**Open loop** (`--model open --rate R` for publish; always for `e2e`).
Requests are scheduled on a seeded Poisson process at `R` per second
(batches for publish, records for e2e), whether or not earlier ones have
finished. Each request's latency is measured **from its intended send
time**, not from when a worker got round to sending it. A stall is then
charged to every request scheduled during it, which removes coordinated
omission. Other details:

* **Scheduling.** A scheduler thread sleeps until each intended time,
  then queues it, and workers take the queued times in order. Any lag in
  the scheduler's own wake-up counts against the server. Linux timer
  slack alone is 50 µs for an ordinary thread, so an open-loop latency
  can include up to about that much that is not the server's.
* **Which requests count.** Latency is sampled for every request intended
  inside the window, wherever it completes. Workers drain the arrivals
  already queued when the window closes, for up to 10 seconds. Throughput
  counts acknowledgements that arrive inside the window.
* **Saturation.** If the server cannot keep up, the queue of arrivals
  grows. The queue holds at most one second of arrivals. Further
  in-window arrivals, and any still queued when the drain gives up, are
  counted in `dropped_arrivals`, and the repetition is marked `saturated`.
  A saturated repetition's latencies **understate** the truth, because
  the dropped requests would have been the slowest. Report the offered
  rate as unsustainable rather than quoting its percentiles.

The open loop reports latency at an offered load. To find the sustainable
rate, use the closed loop's throughput, then run the open loop below it.

## Latency histogram

Latencies are recorded in nanoseconds in a log-linear histogram
(`bench/histogram.hpp`), the layout HdrHistogram uses:

* **Buckets.** Values below 256 ns are counted exactly. Above that, each
  power of two is split into 128 equal sub-buckets, so a bucket's width
  is at most 1/128 (0.78 %) of its lower bound. 7,424 buckets cover the
  whole `uint64` range in 58 KiB of counters.
* **Percentiles.** A percentile is the upper bound of the bucket holding
  that rank, capped at the maximum seen. It is never below the true
  value, and never more than 0.78 % above it.
* **Merging.** Merging is exact: per-thread histograms are added for a
  repetition, and repetitions are added for the summary.

It is written here instead of taken as a dependency, because it is about
160 lines and the tests (`bench/histogram_test.cpp`) check exactly those
properties. Each repetition's JSON includes its non-empty buckets
(`[low, high, count]`), so any other percentile can be recomputed.

**Percentiles need samples.** A percentile q is reported only when at
least 10 samples lie at or beyond it, that is n ≥ 10 / (1 − q/100):

| Percentile | Samples needed |
| --- | ---: |
| p50 | 20 |
| p90 | 100 |
| p99 | 1,000 |
| p99.9 | 10,000 |

Below that the JSON holds `null` and the summary prints `-`, because one or
two samples would decide the figure. `max` is always reported, and it is a
single sample.

## The workloads

| Workload | Measures | Load model | Server-side data |
| --- | --- | --- | --- |
| `publish` | Throughput and acknowledgement latency for a matrix of payload size × records per batch (`--payload-bytes`, `--batch-records`), per durability (`--durability fsync` or `os-buffered`), over `--producers` connections × `--in-flight` concurrent requests each, across `--partitions` | closed or open | RSS, CPU, and the deltas of `rivet_storage_syncs_total` and `rivet_publish_acks_{durable,written}_total` |
| `fetch` | Read throughput and fetch latency from a preloaded topic (`--records`, os-buffered, written in 500-record batches), with `--consumers` readers over `--partitions` partitions, each wrapping to offset 0 at the end | closed | RSS, CPU |
| `e2e` | Producer-to-consumer latency: SDK `Producer` (`--linger-ms`) to an SDK group `Consumer`. Each record carries its intended send time, and latency runs from that time to `poll()` returning it | open (`--rate` records/s) | RSS, CPU, sync counters |
| `slow-consumer` | Backpressure. Producers publish flat out while a consumer fetches at `--consume-rate`, so its lag grows, and `--stalled-readers` connections pipeline `--stalled-requests` 1 MiB fetches each and never read their sockets | n/a (one run, a time series every 250 ms) | `rivet_outbound_queued_bytes`, RSS before the stalled readers and throughout |
| `retention` | Size retention (`--retention-bytes`, `--segment-bytes`) removing segments while `--readers` readers fetch. A reader that falls behind the log start resets to it, and every fetch is checked to be contiguous | closed | `rivet_retention_segments_removed_total`, RSS, CPU |
| `recovery` | Time from `fork()` of `rivetd` to its ready file, after a clean stop or a SIGKILL (`--stop`), on a partition holding `--log-mib` MiB in `--segment-mib` segments, with recovery checkpoints at `--checkpoint-bytes` (`storage.recovery_checkpoint_bytes`; rivetd's default when omitted, 0 disables them), optionally with the offset indexes deleted (`--rebuild-indexes`) | n/a | `active_bytes_scanned` and `from_checkpoint` from rivetd's `partitions_recovered` log line; the active segment's size and its checkpoint's durable size as the start found them |

Notes:

* **Payloads.** Payload bytes come from `mt19937_64` seeded by `--seed`,
  so they are incompressible and identical on every platform. The
  Poisson schedule draws its exponential variates from the same generator
  through `-log(u)`, not through `std::exponential_distribution`, whose
  algorithm differs between standard libraries.
* **Stalled readers.** They speak the wire protocol directly
  (`bench/stalled_reader.cpp`), because the SDK always reads its
  responses. They work only against a plaintext server that does not
  require authentication.
* **Recovery.** Each data directory is prepared once, through `rivetd`,
  with 1 KiB records in 256-record batches (256 KiB, the SDK producer's
  default batch size) on one partition, os-buffered unless `--durability
  fsync`. `rivetd` runs with
  `storage.maintenance_interval = 1s` and `log.level = info`. Each
  repetition then stops the server and times the next start:
  * `--stop clean` sends SIGTERM. The partition closes and writes its
    checkpoint, so startup should resume at the checkpoint's last index
    entry.
  * `--stop kill` first waits 3 s for the checkpoint to settle: an
    os-buffered sync (every 1 s) makes the appended bytes durable, and the
    next maintenance pass writes a checkpoint if the durable extent grew
    by the checkpoint interval since the last one. It then appends
    `--tail-kib` more (default 1 MiB), at full speed, and sends SIGKILL
    at once. The kill therefore lands `--tail-kib` past the last
    checkpoint, plus whatever earlier tails no checkpoint has covered yet,
    or past nothing when no checkpoint exists.
  Before each start the tool reads the active segment and its
  checkpoint, and records the size of the segment, the checkpoint's
  durable size and the bytes after it. After the start it records what
  rivetd says it scanned. Those byte counts do not depend on the
  machine's load; the startup times do.

## What the numbers do not include, and other caveats

* **Client and server share the machine.** The load generator, the SDK
  client threads and `rivetd` run on the same CPUs and talk over
  loopback. Network latency and bandwidth are not measured, and the
  client's CPU use is subtracted from the server's budget.
* **The page cache is warm.** Fetches read data that was just written,
  and recovery reads a directory that was just prepared, so both are
  served from memory. Cold-cache reads and cold recovery are not
  measured: dropping the page cache needs root.
* **The device decides what fsync costs.** `fsync` latency is what this
  device and filesystem charge for `fdatasync`. Devices with power-loss
  protection, or ones that ignore flushes, give very different numbers.
* **Desktop conditions.** CPU frequency scaling (the governor is
  recorded), other processes (the load averages are recorded),
  background writeback and thermal limits all move results. Repetitions
  and their spread are reported so that this is visible, not hidden.
* **One node, default settings.** Every run uses one `rivetd` with
  default settings unless the workload says otherwise. There is no
  replication.
* **A benchmark is not a test.** No workload checks a threshold. In CI,
  the `bench` label runs each workload for half a second to show that the
  tool works. Nothing compares numbers on shared runners, whose
  performance varies from run to run. The nightly soak runs the workloads
  for minutes under ASan+UBSan for correctness only.

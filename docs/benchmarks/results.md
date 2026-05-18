# Benchmark results

Measured on 2026-11-15, 18:00 to 18:19 UTC, with `rivet-bench` at commit
`5e9cc80` (clean tree), using the methods in
[methodology.md](methodology.md). The machine is a developer desktop, and
**it was busy with other work for the whole run**: parallel compiler jobs
and batches of Python processes that kept CPU pressure at 6–63 %. The
figures show what this build did on this machine under that contention.
They are neither its capacity nor anything like production hardware. Their
main use is as a baseline to compare later commits against, measured the
same way.

**Which code was measured.** `5e9cc80` is a commit of Noureddine Mermoune's branch
from before that branch was rebased onto `main`; it is not in `main`'s
history. Its tree is `main` at `45ebe63` plus Noureddine Mermoune's 11 commits up to
then, which reached `main` rebased as `05aea32` to `aae4d3b`. It lacks
everything that reached `main` in the same integration:

* partition repair;
* online-backup capture;
* recovery checkpoints (ADR 0007);
* the SDK's TLS and idempotent producer;
* DescribeGroup and AlterTopicConfig;
* `rivetctl`.

`rivet-bench` publishes in plaintext, without idempotence or compression, so
of these only the recovery checkpoints change what it exercises, in two
ways:

* **Recovery time.** On current `main`, a clean stop writes a checkpoint for
  each active segment, and the next start scans the active segment only
  from its last checkpointed index entry. At `5e9cc80` it scanned the whole
  active segment. The first recovery table below therefore describes the
  older code; [the section after it](#recovery-after-a-clean-stop-and-after-a-crash-main-at-3b0ec9a-2026-11-16)
  measures `main` after clean stops and after crashes, before and after
  the fix in `66763dc` that the measurement led to.
* **Publish throughput.** On current `main`, every 8 MiB appended to a
  partition (`storage.recovery_checkpoint_bytes`) costs a checkpoint write
  with two `fsync`s, at maintenance time. That cost is not in the figures
  below.

## Machine and build

| | |
| --- | --- |
| CPU | AMD Ryzen 5 5600G, 6 cores / 12 threads, `amd-pstate-epp` driver, governor `powersave`, EPP `balance_performance` |
| Memory | 24,490,196 kB (23.4 GiB) |
| Storage | `/dev/nvme0n1p3`, ext4 (`rw,relatime`, default `data=ordered` journal), NVMe "MSI M461 1TB", volatile write cache (`write back`), so every `fdatasync` is a device flush |
| OS | Zorin OS 18.1, Linux 7.0.0-43-generic x86_64 |
| Build | `release` preset: RelWithDebInfo, `-O2 -g -DNDEBUG`, GCC 13.3.0, no sanitizer |
| Server | `rivetd` started by `rivet-bench` per run, default configuration, loopback, data under `/tmp` on the disk above |
| Client | `rivet-bench` on the same machine, through the SDK, over loopback |

**Contention.** Each run's JSON records the load averages and pressure
stall information at its start and end. Across the 15 runs:

* The 1-minute load average was 6.9 to 34.2 on 12 logical CPUs.
* CPU pressure ("some", avg60) was 6 to 63 %: for that share of each
  minute, at least one runnable task was waiting for a CPU.
* I/O pressure was 1 to 10 %.
* Memory pressure was 0, except 0.14 % at the end of the fsync matrix.

An earlier attempt at the same suite was stopped after its first workload.
The machine had started swapping (1 GiB of swap in use, memory pressure
"full" 15 % over 5 minutes), and its numbers are not used. Treat a large
spread between repetitions below as contention, not as a property of
Rivet. Where one repetition differs sharply from the others, the text says
so.

## Reproducing

```sh
cmake --preset release && cmake --build --preset release --target rivet-bench
bench/suite.sh build/release results/     # all of the below, about 20 minutes
bench/suite.sh build/release results/ publish-fsync   # one run
```

Each section names its suite run and the `rivet-bench` command behind it.
The defaults apply: 2 s warm-up, 10 s measurement, 3 repetitions, seed 1.
The data from this run is in [`data/2026-11-15/`](data/2026-11-15/): one
file per suite run, exactly as `rivet-bench` wrote it, with two changes.
The per-repetition histogram buckets are removed, which cuts the files
from 980 KB to 138 KB; every percentile, count, minimum and maximum is kept.
Paths are made relative to the source tree. Rates below are the mean ± the
sample standard deviation over the 3 repetitions, with the minimum and
maximum repetition in brackets. Latency percentiles are over all 3
repetitions together. A dash means too few samples for that percentile
(methodology: at least 10 beyond it).

## Publish: payload size × batch size

One connection, one request in flight, closed loop.

**fsync topic** (`publish-fsync`: `rivet-bench publish --durability fsync`):

| Payload | Records/batch | Records/s | MiB/s | Ack p50 | p99 | max | Syncs/s |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | 207 ± 99 [105, 304] | 0.02 | 3.77 ms | 22.0 ms | 33.9 ms | 207 |
| 100 B | 10 | 2,361 ± 731 [1,651, 3,112] | 0.23 | 3.19 ms | 13.6 ms | 154 ms | 236 |
| 100 B | 100 | 18,259 ± 804 [17,510, 19,108] | 1.74 | 5.31 ms | 13.4 ms | 63.0 ms | 183 |
| 1,000 B | 1 | 281 ± 116 [162, 394] | 0.27 | 2.69 ms | 11.0 ms | 183 ms | 281 |
| 1,000 B | 10 | 2,795 ± 1,160 [1,566, 3,870] | 2.67 | 2.77 ms | 18.9 ms | 43.6 ms | 280 |
| 1,000 B | 100 | 20,433 ± 4,978 [14,739, 23,960] | 19.5 | 3.90 ms | 16.1 ms | 40.4 ms | 205 |
| 10,000 B | 1 | 202 ± 18 [191, 222] | 1.92 | 3.77 ms | 17.8 ms | 45.8 ms | 202 |
| 10,000 B | 10 | 1,408 ± 102 [1,309, 1,512] | 13.4 | 5.90 ms | 24.4 ms | 46.8 ms | 141 |
| 10,000 B | 100 | 6,176 ± 829 [5,520, 7,108] | 58.9 | 14.0 ms | 43.3 ms | 160 ms | 62 |

**os-buffered topic** (`publish-os-buffered`: `rivet-bench publish
--durability os-buffered`):

| Payload | Records/batch | Records/s | MiB/s | Ack p50 | p99 | p99.9 | max |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | 490 ± 247 [322, 775] | 0.05 | 1.35 ms | 8.52 ms | 12.1 ms | 41.0 ms |
| 100 B | 10 | 12,312 ± 6,579 [5,987, 19,119] | 1.17 | 0.35 ms | 5.54 ms | 10.7 ms | 705 ms |
| 100 B | 100 | 126,582 ± 71,977 [63,759, 205,118] | 12.1 | 0.37 ms | 5.87 ms | 12.9 ms | 438 ms |
| 1,000 B | 1 | 1,663 ± 811 [778, 2,370] | 1.59 | 0.31 ms | 4.98 ms | 8.45 ms | 15.3 ms |
| 1,000 B | 10 | 6,998 ± 1,919 [4,862, 8,578] | 6.67 | 0.49 ms | 7.27 ms | 17.8 ms | 483 ms |
| 1,000 B | 100 | 40,545 ± 3,057 [37,960, 43,920] | 38.7 | 1.53 ms | 10.8 ms | 44.0 ms | 371 ms |
| 10,000 B | 1 | 1,448 ± 63 [1,405, 1,520] | 13.8 | 0.39 ms | 4.85 ms | 10.7 ms | 37.9 ms |
| 10,000 B | 10 | 5,785 ± 1,913 [3,912, 7,737] | 55.2 | 0.82 ms | 7.27 ms | 36.7 ms | 302 ms |
| 10,000 B | 100 | 8,758 ± 3,958 [4,350, 12,009] | 83.5 | 7.18 ms | 38.3 ms | – | 2,338 ms |

What the data shows:

* **One sync per fsync acknowledgement.** With one request in flight,
  the fsync topic ran exactly one `fdatasync` per publish (syncs per
  second = batches per second in every row), so its throughput is the
  sync rate times the batch size. The sync rate was 141 to 281 per
  second, with acknowledgement p50 between 2.7 and 5.9 ms. The exception
  is the 1 MB batches (10,000 B × 100), at 62 syncs per second and 14 ms.
  Batching is therefore what makes fsync throughput: 100 records per
  batch gave 31 to 88 times the records per second of 1 record per
  batch.
* **os-buffered.** Without a sync per publish, the p50 for batches up
  to 100 KB was 0.31 to 1.5 ms. The server ran 6 to 10 `fdatasync`s in
  each 10 s window, which is the default 1 s
  `storage.os_buffered_sync_interval`, whatever the publish rate.
* **The tails and the spread.** Some os-buffered rows have maxima of
  0.3 to 2.3 s, and some repetitions differ by up to 3.2× (100 B × 100:
  63,759 to 205,118 records/s). They came while CPU pressure was 20 to
  63 %. This run cannot separate them from the contention, so they are
  not a measured property of the code.
* **Memory.** Server peak RSS stayed between 7.9 and 15.7 MiB in every
  publish case.

These sync latencies are several times what the same build saw on a
quieter machine. In an exploratory run on the same build and machine at a load average of 6.9,
1,000 B × 10 on fsync gave 12,030 records/s with ack p50 0.82 ms. That run
was 1 repetition of 3 s and is not part of this data set. One likely cause
is that ext4's `data=ordered` journal makes every `fdatasync` commit the
transaction, so it also waits for other processes' dirty data. The
concurrent compiler jobs wrote plenty of it. This run did not test that
explanation.

## Publish: connections and requests in flight

1,000 B × 10 records per batch, fsync, closed loop.

| Run | Connections × in flight | Records/s | Ack p50 | p99 | max | Batches per sync |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `publish-fsync` (row above) | 1 × 1 | 2,795 ± 1,160 [1,566, 3,870] | 2.77 ms | 18.9 ms | 43.6 ms | 1.0 |
| `publish-c4`: `--producers 4` | 4 × 1 | 3,352 ± 2,506 [666, 5,626] | 7.44 ms | 143 ms | 788 ms | 1.8 |
| `publish-c4-f4`: `--producers 4 --in-flight 4` | 4 × 4 | 3,438 ± 2,663 [1,162, 6,366] | 29.8 ms | 522 ms | 777 ms | 2.2 |
| `publish-c16`: `--producers 16` | 16 × 1 | 13,016 ± 3,682 [8,865, 15,889] | 10.6 ms | 37.0 ms | 81.7 ms | 2.9 |

The commands are `rivet-bench publish --payload-bytes 1000
--batch-records 10` plus the options shown. Concurrent publishes to the
partition share syncs: batches per second divided by
`rivet_storage_syncs_total` per second rose from 1.0 with one request in
flight to 2.9 with 16 connections. At 16 connections the partition took
13,016 records/s, 4.7 times one connection. The 4-connection rows varied
by 5 to 8 times between repetitions, too much to rank them against each
other.

## Publish: open loop

1,000 B × 10 records per batch, fsync, one connection, a seeded Poisson
schedule of batches. Latency runs from each request's intended send time.

| Run | Offered | Achieved records/s | Ack p50 | p99 | p99.9 | max | Saturated |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| `publish-open-500`: `--model open --rate 500` | 500 batches/s | 5,020 ± 31 | 2.31 ms | 612 ms | 629 ms | 631 ms | no |
| `publish-open-1000`: `--model open --rate 1000` | 1,000 batches/s | 6,598 ± 4,276 [2,112, 10,628] | 497 ms | 7,583 ms | 8,168 ms | 8,168 ms | yes, all 3 repetitions (10,258 arrivals dropped) |

At 500 batches per second, the server kept up in all three repetitions.
The first repetition, however, hit a stall, with latencies up to 631 ms.
Its p50 was 296 ms against 2.1 and 1.0 ms in the other two. The open loop charges
that stall to every request scheduled during it, which is why the merged
p99 is 612 ms. The closed-loop row with the same batch shape has a p99 of
18.9 ms, because a closed loop simply stops sending during a stall. That
is the coordinated omission the open loop exists to avoid.

At 1,000 batches per second the offered rate was beyond what the server
sustained at the time. Per the methodology, that row says this rate was
not sustainable then, and its percentiles understate the truth. The
earlier exploratory closed-loop run on a quieter machine did about 1,200
batches per second. This run did not establish the sustainable rate under
quiet conditions.

## Fetch

Preloaded os-buffered topic, 1,000 B records, 1 MiB fetches, readers
looping over their partitions. The data is in the page cache.

| Run | Readers × partitions | Records/s | MiB/s | Fetch p50 | p99 | max | Server CPU |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| `fetch-c4-p4`: `rivet-bench fetch` | 4 × 4 | 671,682 ± 649,944 [275,869, 1,421,790] | 641 [263, 1,356] | 2.95 ms | 25.2 ms | 46.6 ms | 1.42 cores |
| `fetch-c1-p1`: `--consumers 1 --partitions 1` | 1 × 1 | 116,223 ± 7,649 [108,094, 123,278] | 111 [103, 118] | 7.70 ms | 19.5 ms | 33.7 ms | 0.30 cores |

The best 4-reader repetition delivered 1,356 MiB/s at a 2.6 ms fetch p50,
using 2.0 server cores. The other two delivered 263 and 303 MiB/s. Over
the run, CPU pressure on the machine went from 6 to 12 %. The single
reader's 7.7 ms per 1 MiB fetch includes the SDK decoding about 1,000 records into
`Message` objects on the same contended CPUs.

## End-to-end latency

SDK `Producer` (linger 1 ms) to an SDK group `Consumer`, 100 B records,
open loop. Latency runs from the intended send time to `poll()` returning
the record. No record sent in a window went missing.

| Run | Rate | Durability | p50 | p90 | p99 | p99.9 | max | Samples |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `e2e-fsync-1000`: `rivet-bench e2e --rate 1000` | 1,000/s | fsync | 6.26 ms | 12.8 ms | 24.6 ms | 38.3 ms | 54.7 ms | 30,213 |
| `e2e-fsync-5000`: `--rate 5000` | 5,000/s | fsync | 7.57 ms | 15.5 ms | 27.0 ms | 43.3 ms | 55.2 ms | 150,031 |
| `e2e-os-buffered-5000`: `--rate 5000 --durability os-buffered` | 5,000/s | os-buffered | 1.84 ms | 4.88 ms | 9.04 ms | 14.2 ms | 19.2 ms | 150,023 |

At 5,000 records/s, fsync cost 5.7 ms at p50 over os-buffered. Raising
the fsync rate 5-fold moved its p50 by 1.3 ms. The server counters show
why. Syncs stayed at 3,108 to 3,395 per 10 s window at both rates, while
durable publishes rose only from 3,963–4,200 to 5,475–6,287 per window.
The producer packed more records into each publish (linger 1 ms, up to
16 batches in flight), and concurrent publishes shared syncs.

## Backpressure: slow consumer and stalled readers

`slow-consumer`: `rivet-bench slow-consumer --duration 20`. Two producers
publish 1,000 B records flat out to one partition. One consumer fetches
paced at 2,000 records/s, and 2 stalled readers each pipeline 64 fetches
of 1 MiB and never read.

| Measure | Value |
| --- | --- |
| Produced | 23,359 records/s |
| Paced consumer's lag | 38,300 records at 0.25 s, 264,400 at 10 s, 463,900 at 20 s |
| Server RSS before the stalled readers | 9,404 KiB |
| Server RSS with them, 79 samples over 20 s | 82,732 to 96,924 KiB, highest in the first sample |
| `rivet_outbound_queued_bytes` | 74,437,224 B in the first sample (0.25 s) and the last, maximum 74,539,236 B |

The paced consumer's lag reached 463,900 records with the server's
memory unaffected before the stalled readers opened (9,404 KiB). The
protocol is pull-based, so unread records wait in the log, not in the
server's buffers.
The stalled readers are what exercise backpressure. Their queued
responses reached 35.5 MiB per connection within a quarter of a second
and then stayed flat for 20 s. RSS did not grow after the first sample.
The documented bound for a session is the outbound limit plus the
responses of the requests in flight (`src/server/server_config.hpp`):
with the defaults and 1 MiB fetches, 8 MiB + 32 × about 1 MiB ≈ 40 MiB.
The measurement stays under that bound. So the queue is bounded, but
well above the 8 MiB `server.outbound_queue_bytes` alone. To bound it
more tightly, lower `server.max_in_flight_requests` or the size of the
clients' fetches.

## Retention under concurrent readers

`retention`: `rivet-bench retention`. 1,000 B records in batches of 50 on
an fsync topic with 1 MiB segments and 4 MiB size retention, one
producer, 2 readers from the log start, maintenance every 100 ms.

| Repetition | Published | Read (both readers) | Segments removed | Resets to log start | Reader errors | Non-contiguous fetches | Server RSS |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 14,220 records/s | 28,440 records/s | 148 | 0 | 0 | 0 | 9,088 → 9,464 KiB |
| 2 | 11,340 records/s | 22,685 records/s | 120 | 0 | 0 | 0 | 14,920 → 14,968 KiB |
| 3 | 7,834 records/s | 15,653 records/s | 83 | 0 | 0 | 0 | 16,724 → 16,724 KiB |

Retention removed 351 segments while the readers fetched. No fetch
returned an error, and none returned records out of sequence from the
offset asked for. The readers kept up, so none fell behind the log start.
Peak RSS over the run was 17,528 KiB. Publish throughput fell from one
repetition to the next, from 14,220 to 7,834 records/s, and this run does
not show why.

## Recovery time against log size (at 5e9cc80, before recovery checkpoints)

Measured at `5e9cc80` with the run above. It predates recovery checkpoints,
so the active segment was always scanned in full; see the next section for
current `main`.

`recovery`: `rivet-bench recovery --log-mib 0,64,256,1024`. Time from
`fork()` of `rivetd` to its ready file. The directories hold 1 KiB records
in 64 MiB segments, and the page cache is warm.

| Log | Bytes on disk | Segments | Indexes | Startup to ready, mean ± sd [min, max] |
| ---: | ---: | ---: | --- | --- |
| 0 | 0 | 0 | present | 49.0 ± 18.7 ms [27.9, 63.6] |
| 0 | 0 | 0 | deleted | 36.3 ± 12.6 ms [25.0, 49.9] |
| 64 MiB | 68,370,496 | 2 | present | 48.6 ± 5.4 ms [42.4, 51.9] |
| 64 MiB | 68,370,496 | 2 | deleted | 133.7 ± 54.5 ms [98.7, 196.4] |
| 256 MiB | 273,481,888 | 5 | present | 44.1 ± 7.7 ms [39.3, 52.9] |
| 256 MiB | 273,481,888 | 5 | deleted | 545.5 ± 248.1 ms [259.8, 707.1] |
| 1 GiB | 1,093,927,456 | 17 | present | 89.4 ± 5.4 ms [85.0, 95.4] |
| 1 GiB | 1,093,927,456 | 17 | deleted | 1,339.9 ± 374.4 ms [1,043.5, 1,760.6] |

With valid indexes, startup stayed under 100 ms up to 1 GiB. Recovery
then checks each sealed segment's header and the first and last batch
boundaries its index implies, and scans only the active segment
(`docs/contracts/delivery.md` §8). Without indexes it rebuilds each one
from its segment, which took 1.0 to 1.8 s for 1 GiB (about 1.3 ms per
MiB at the mean) and grew with size. The two empty-directory rows differ
only by noise, since there are no indexes to delete.

## Recovery after a clean stop and after a crash (main at 3b0ec9a, 2026-11-16)

Measured on 2026-11-16, 00:07 to 00:11 UTC, on `main` at `3b0ec9a`,
release build, with `rivet-bench` at `de501e8` (`3b0ec9a` plus the `--stop`
mode; the fsync run at `49aad82`, which adds only `--durability`). Those two
commits are this branch's from before it was rebased onto `66763dc`; the
JSON names them. The second finding below was a bug, fixed in `66763dc`;
[the next section](#recovery-after-the-fix-main-at-66763dc-2026-11-16)
measures the fixed code. This section stays as measured. It ran on the same machine and storage as the main run, with
no build of this session running. Other sessions kept it busy: the
1-minute load average was 17.9 to 21.1 and CPU pressure (some, avg60) 27
to 33 %, I/O pressure 1 to 4 %, memory pressure 0 to 0.06 %. The
data is in [`data/2026-11-16/`](data/2026-11-16/), one file per run below,
with paths made relative.

```sh
bench/suite.sh build/release results/ recovery-clean recovery-kill \
    recovery-clean-no-checkpoints recovery-kill-no-checkpoints recovery-kill-16mib-tail \
    recovery-kill-16mib-tail-fsync
```

The setup ([methodology](methodology.md)):

* **Data.** One os-buffered partition (fsync in the last run) with 64 MiB
  segments, written with 256 KiB batches of 1 KiB records.
* **Server.** `rivetd` runs with a 1 s maintenance interval and recovery
  checkpoints at the default 8 MiB, or off (`--checkpoint-bytes 0`).
* **Clean runs** stop with SIGTERM before each of 3 starts.
* **Kill runs** wait 3 s for the checkpoint to settle, append 1 MiB
  (16 MiB in the last two runs), then SIGKILL before each start.

Each row lists the three repetitions in order:

* the active segment's size when stopped;
* the durable size of its checkpoint (– for none);
* the bytes after that;
* the bytes `rivetd` reports scanning (`active_bytes_scanned`);
* whether it started from the checkpoint (`from_checkpoint`).

The scanned bytes are what the run is for. Unlike the times, they do not
depend on the load.

**Clean stop, checkpoints at 8 MiB** (`recovery-clean`):

| Log (MiB) | Segments | Active segment (MiB) | Checkpoint durable (MiB) | After it (MiB) | Scanned (MiB) | From checkpoint | Startup ms |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 0 | 1 | 0.00, 0.00, 0.00 | –, –, – | 0.00, 0.00, 0.00 | 0.00, 0.00, 0.00 | 0, 0, 0 | 39.4 ± 0.6 [38.8, 39.8] |
| 64 | 2 | 1.27, 1.27, 1.27 | 1.27, 1.27, 1.27 | 0.00, 0.00, 0.00 | 0.25, 0.25, 0.25 | 1, 1, 1 | 51.7 ± 12.4 [41.5, 65.5] |
| 256 | 5 | 5.09, 5.09, 5.09 | 5.09, 5.09, 5.09 | 0.00, 0.00, 0.00 | 0.25, 0.25, 0.25 | 1, 1, 1 | 59.0 ± 17.6 [44.5, 78.6] |
| 1024 | 17 | 20.38, 20.38, 20.38 | 20.38, 20.38, 20.38 | 0.00, 0.00, 0.00 | 0.25, 0.25, 0.25 | 1, 1, 1 | 56.8 ± 16.0 [38.7, 69.1] |

**Clean stop, checkpoints off** (`recovery-clean-no-checkpoints`):

| Log (MiB) | Segments | Active segment (MiB) | Checkpoint durable (MiB) | After it (MiB) | Scanned (MiB) | From checkpoint | Startup ms |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 0 | 1 | 0.00, 0.00, 0.00 | –, –, – | 0.00, 0.00, 0.00 | 0.00, 0.00, 0.00 | 0, 0, 0 | 41.8 ± 11.6 [28.4, 49.5] |
| 64 | 2 | 1.27, 1.27, 1.27 | –, –, – | 1.27, 1.27, 1.27 | 1.27, 1.27, 1.27 | 0, 0, 0 | 40.0 ± 3.5 [36.2, 43.1] |
| 256 | 5 | 5.09, 5.09, 5.09 | –, –, – | 5.09, 5.09, 5.09 | 5.09, 5.09, 5.09 | 0, 0, 0 | 111.2 ± 25.1 [86.1, 136.4] |
| 1024 | 17 | 20.38, 20.38, 20.38 | –, –, – | 20.38, 20.38, 20.38 | 20.38, 20.38, 20.38 | 0, 0, 0 | 67.2 ± 8.4 [58.6, 75.3] |

**SIGKILL 1 MiB after the settled checkpoint, checkpoints at 8 MiB**
(`recovery-kill`):

| Log (MiB) | Segments | Active segment (MiB) | Checkpoint durable (MiB) | After it (MiB) | Scanned (MiB) | From checkpoint | Startup ms |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 0 | 1 | 1.02, 2.04, 3.06 | –, –, – | 1.02, 2.04, 3.06 | 1.02, 2.04, 3.06 | 0, 0, 0 | 50.6 ± 15.6 [40.1, 68.6] |
| 64 | 2 | 2.29, 3.31, 4.33 | –, –, – | 2.29, 3.31, 4.33 | 2.29, 3.31, 4.33 | 0, 0, 0 | 71.9 ± 15.6 [60.9, 89.7] |
| 256 | 5 | 6.11, 7.13, 8.15 | –, –, – | 6.11, 7.13, 8.15 | 6.11, 7.13, 8.15 | 0, 0, 0 | 63.1 ± 9.5 [52.9, 71.8] |
| 1024 | 17 | 21.39, 22.41, 23.43 | 20.38, 20.38, 20.38 | 1.02, 2.04, 3.06 | 1.27, 2.29, 3.31 | 1, 1, 1 | 50.1 ± 12.3 [38.5, 62.9] |

**SIGKILL 1 MiB after the settled checkpoint, checkpoints off**
(`recovery-kill-no-checkpoints`):

| Log (MiB) | Segments | Active segment (MiB) | Checkpoint durable (MiB) | After it (MiB) | Scanned (MiB) | From checkpoint | Startup ms |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 0 | 1 | 1.02, 2.04, 3.06 | –, –, – | 1.02, 2.04, 3.06 | 1.02, 2.04, 3.06 | 0, 0, 0 | 30.8 ± 10.2 [24.2, 42.5] |
| 64 | 2 | 2.29, 3.31, 4.33 | –, –, – | 2.29, 3.31, 4.33 | 2.29, 3.31, 4.33 | 0, 0, 0 | 62.6 ± 19.7 [40.2, 77.3] |
| 256 | 5 | 6.11, 7.13, 8.15 | –, –, – | 6.11, 7.13, 8.15 | 6.11, 7.13, 8.15 | 0, 0, 0 | 95.1 ± 10.9 [82.8, 103.6] |
| 1024 | 17 | 21.39, 22.41, 23.43 | –, –, – | 21.39, 22.41, 23.43 | 21.39, 22.41, 23.43 | 0, 0, 0 | 125.9 ± 17.9 [112.8, 146.3] |

**SIGKILL 16 MiB after the settled checkpoint, checkpoints at 8 MiB**
(`recovery-kill-16mib-tail`: `--log-mib 1024 --stop kill --tail-kib
16384`):

| Log (MiB) | Segments | Active segment (MiB) | Checkpoint durable (MiB) | After it (MiB) | Scanned (MiB) | From checkpoint | Startup ms |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 1024 | 17, 17, 18 | 36.68, 52.98, 5.35 | 20.38, 20.38, – | 16.30, 32.60, 5.35 | 16.56, 32.86, 5.35 | 1, 1, 0 | 113.6 ± 44.9 [63.0, 148.7] |

**The same on an fsync partition** (`recovery-kill-16mib-tail-fsync`: as
above with `--durability fsync`; measured at `49aad82`, which adds only
that option, 00:17 to 00:18 UTC, load average 16.5 to 18.7, CPU pressure
25 to 29 %):

| Log (MiB) | Segments | Active segment (MiB) | Checkpoint durable (MiB) | After it (MiB) | Scanned (MiB) | From checkpoint | Startup ms |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 1024 | 17, 17, 18 | 36.68, 52.98, 5.35 | 31.33, 36.68, – | 5.35, 16.30, 5.35 | 5.60, 16.56, 5.35 | 1, 1, 0 | 82.9 ± 12.4 [75.4, 97.2] |

In every one of the 54 starts, the bytes scanned are either exactly
the bytes after the checkpoint plus 0.25 MiB, or, without a checkpoint,
the whole active segment after its header. Sealed segments add nothing at
any log size. What the counts show:

* **A clean stop scans one batch, not one index interval.** With a
  checkpoint, every clean start scanned 0.25 MiB (267,072 bytes), the
  last 256 KiB batch, whatever the size of the active segment (1.27 to
  20.38 MiB). Recovery resumes at the checkpoint's last index entry, and
  with batches larger than the index interval that entry is the start of
  the last batch. ADR 0007 said a clean restart scans "at most one index
  interval (4 KiB by default)". Measured, it is one index interval or
  the last batch, whichever is larger: up to the topic's batch limit
  (4 MiB by default). The ADR now states that bound (amended in
  `66763dc`; the re-verification of the last batch is kept on purpose). Without checkpoints the whole active segment is
  scanned, as at `5e9cc80`.
* **After a crash, the scan is the bytes after the checkpoint.** With 8
  MiB checkpoints and a 20.38 MiB active segment, the kills scanned 1.27,
  2.29 and 3.31 MiB, against 21.39 to 23.43 MiB without checkpoints.
  Below 8 MiB of durable growth no checkpoint is written, so the 0, 64
  and 256 MiB rows scan their whole active segment either way. That is
  within the interval.
* **At `3b0ec9a`, ADR 0007's bound did not hold across repeated crashes
  of an os-buffered partition.** Within one interval the cost grows past 8 MiB
  as expected: the first 16 MiB kill scanned 16.56 MiB, all appended
  within one maintenance interval. The second kill scanned 32.86 MiB, the
  first tail and the second, although the server had run for the 3 s
  settle (three maintenance passes) with 16 MiB of recovered data past
  its checkpoint. That is more than the checkpoint interval plus one
  maintenance interval of appends. The cause is in
  `PartitionLog::open` and `sync()`: after a crash, an os-buffered
  partition's durable extent is reset to the checkpoint's prefix. The
  recovered tail is not marked unsynced, so the background sync skips it,
  and no checkpoint can cover it until a new append is synced. Until then
  every further crash rescans it, and the rescans add up to the active
  segment's size. The same gap left a recovered tail, already visible to
  consumers, unsynced beyond `os_buffered_sync_interval`. `66763dc` now
  marks such a tail unsynced at recovery. The 1 MiB kill runs show the same accumulation at
  smaller sizes (1.02, 2.04, 3.06 MiB after the checkpoint). An fsync
  partition syncs the recovered tail during recovery, and the measurement
  agrees. Its second kill scanned only its own 16 MiB tail (16.56 MiB),
  because the settle after the first restart checkpointed everything
  recovered (durable size 36.68 MiB). Its first kill scanned 5.60 MiB,
  because a maintenance pass wrote a checkpoint while that tail was being
  appended.
* **Time.** Startup took 24 to 149 ms. The kills of the 1 GiB log took
  50.1 ms on average with checkpoints and 125.9 ms without, for about 2.3
  and 22.4 MiB scanned. Every other difference between rows is within the
  spread, which the machine's load explains as well as the code.

## Recovery after the fix (main at 66763dc, 2026-11-16)

`66763dc` makes recovery mark an os-buffered partition unsynced when its
active segment extends past the known-durable prefix. The background sync
then covers the recovered tail within `os_buffered_sync_interval`, and the
next maintenance pass can checkpoint it. The three kill runs were measured
again on 2026-11-16, 00:43 to 00:46 UTC, on `main` at `66763dc` with
`rivet-bench` at `6a3f677` (this branch rebased onto it; clean tree),
release build, with no build of this session running. Load average 16.6
to 19.4, CPU pressure (some, avg60) 31 to 43 %, I/O pressure under 0.4 %,
memory pressure at most 0.03 %. Data:
[`data/2026-11-16/after-66763dc/`](data/2026-11-16/after-66763dc/).

```sh
bench/suite.sh build/release results/ recovery-kill-16mib-tail \
    recovery-kill-16mib-tail-fsync recovery-kill
```

**SIGKILL 16 MiB after the settled checkpoint, os-buffered**
(`recovery-kill-16mib-tail`):

| Log (MiB) | Segments | Active segment (MiB) | Checkpoint durable (MiB) | After it (MiB) | Scanned (MiB) | From checkpoint | Startup ms |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 1024 | 17, 17, 18 | 36.68, 52.98, 5.35 | 32.60, 36.68, – | 4.08, 16.30, 5.35 | 4.33, 16.56, 5.35 | 1, 1, 0 | 91.1 ± 42.9 [55.2, 138.6] |

**The same on an fsync partition** (`recovery-kill-16mib-tail-fsync`):

| Log (MiB) | Segments | Active segment (MiB) | Checkpoint durable (MiB) | After it (MiB) | Scanned (MiB) | From checkpoint | Startup ms |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 1024 | 17, 17, 18 | 36.68, 52.98, 5.35 | 20.38, 36.68, – | 16.30, 16.30, 5.35 | 16.56, 16.56, 5.35 | 1, 1, 0 | 103.0 ± 33.3 [80.4, 141.3] |

**SIGKILL 1 MiB after the settled checkpoint, os-buffered** (`recovery-kill`):

| Log (MiB) | Segments | Active segment (MiB) | Checkpoint durable (MiB) | After it (MiB) | Scanned (MiB) | From checkpoint | Startup ms |
| ---: | ---: | --- | --- | --- | --- | --- | --- |
| 0 | 1 | 1.02, 2.04, 3.06 | –, –, – | 1.02, 2.04, 3.06 | 1.02, 2.04, 3.06 | 0, 0, 0 | 79.0 ± 27.8 [51.1, 106.6] |
| 64 | 2 | 2.29, 3.31, 4.33 | –, –, – | 2.29, 3.31, 4.33 | 2.29, 3.31, 4.33 | 0, 0, 0 | 93.3 ± 27.9 [62.2, 116.0] |
| 256 | 5 | 6.11, 7.13, 8.15 | –, –, – | 6.11, 7.13, 8.15 | 6.11, 7.13, 8.15 | 0, 0, 0 | 81.3 ± 40.7 [55.0, 128.2] |
| 1024 | 17 | 21.39, 22.41, 23.43 | 20.38, 21.39, 22.41 | 1.02, 1.02, 1.02 | 1.27, 1.27, 1.27 | 1, 1, 1 | 69.6 ± 20.6 [49.5, 90.6] |

The rule found before still holds in all 18 starts. With a checkpoint,
the scan is the bytes after it plus exactly 267,072 bytes; without one,
it is the whole active segment.

* **The tail no longer accumulates.** In the second 16 MiB kill on the
  os-buffered partition, the checkpoint covered everything recovered
  (36.68 MiB), and the start scanned only that kill's own tail:
  16.56 MiB, against 32.86 MiB before the fix. That is what the fsync
  partition did both before and after. In the 1 MiB kills on the 1 GiB
  log, the checkpoint now advances with each recovery (20.38, 21.39,
  22.41 MiB), so every start scanned 1.27 MiB, where before the fix the
  scans grew 1.27, 2.29, 3.31 MiB.
* **Within ADR 0007's bound.** The largest scan after a crash with a
  checkpoint was 16.56 MiB: 16 MiB appended within one maintenance
  interval (1 s here), plus the 0.25 MiB batch. The bound is the
  checkpoint interval (8 MiB) plus one maintenance interval of appends
  (16 MiB), plus one batch. Nothing exceeded it.
* **Unchanged where there is no checkpoint.** With less than 8 MiB of
  durable growth since the segment started, no checkpoint is written, so
  the 0, 64 and 256 MiB rows still scan their whole active segment, as
  before the fix. The first os-buffered 16 MiB kill scanned 4.33 MiB: a
  maintenance pass checkpointed most of that tail (durable 32.60 MiB)
  while it was being appended; in the fsync run no pass fell inside the
  tail this time.
* **Time.** Startup took 49 to 141 ms, under somewhat more CPU pressure
  than the first run. The rows differ by less than their spread.

## Not measured

Nothing in this run measured the following:

* **A quiet machine.** No run here had CPU pressure below 6 %. The one
  quieter figure quoted above (12,030 records/s at ack p50 0.82 ms) comes
  from a single exploratory run, not from this data set.
* **Cold page cache.** Fetching data not in memory, and recovery on a
  cold cache, need root to drop the caches.
* **Other clients and links.** A client on another machine, and so any
  network latency or bandwidth.
* **Security and compression.** TLS, authentication with tokens, ACL
  checks, and zstd compression in the producer (`rivet-bench` connects
  in plaintext, as `anonymous`, without compression).
* **Partitions.** Several partitions in one publish run, and topics or
  partitions in the hundreds.
* **Recovery of many partitions.** Every recovery run has one partition,
  and only the 16 MiB-tail kill was run on an fsync partition as well.
* **Groups.** Consumer-group rebalance time.
* **Other producer modes and retention.** Idempotent-producer overhead,
  and time-based retention.
* **Long runs.** Runs longer than a minute on the optimised build. The
  nightly soak runs minutes of load under ASan for correctness, not for
  numbers.

# Storage format, version 1

Status: normative. A reader must refuse any structure whose version it does
not implement (`unsupported_format`) rather than guess.

All integers are little-endian and encoded field by field
(`src/base/bytes.hpp`). Checksums are CRC-32C (Castagnoli) and exist to
detect accidental corruption; they do not authenticate anything.

## Record batch

The batch is the unit of append, durability, checksumming and transfer. The
same encoding is used on disk and on the wire, so a fetch returns stored
batches without re-encoding, and the client verifies the same checksum the
server wrote.

| Offset | Size | Field | Rules |
| ---: | ---: | --- | --- |
| 0 | 4 | `magic` | `0x31425652` (bytes `R V B 1`) |
| 4 | 4 | `batch_length` | Total bytes including this header; `64 <= batch_length <= limit` |
| 8 | 4 | `crc` | CRC-32C of bytes `[12, batch_length)` |
| 12 | 2 | `format_version` | `1` |
| 14 | 2 | `attributes` | bits 0–2 compression (`0` = none, `1` = zstd); bit 3 producer fields present; other bits zero |
| 16 | 8 | `base_offset` | Offset of the first record. Assigned by the server; producers send `0` |
| 24 | 4 | `record_count` | `>= 1` |
| 28 | 4 | reserved | zero |
| 32 | 8 | `first_timestamp_ms` | Timestamp of the first record |
| 40 | 8 | `max_timestamp_ms` | Largest record timestamp in the batch |
| 48 | 8 | `producer_id` | `0` unless bit 3 is set |
| 56 | 2 | `producer_epoch` | `0` unless bit 3 is set |
| 58 | 2 | reserved | zero |
| 60 | 4 | `base_sequence` | `0` unless bit 3 is set |
| 64 | … | records | `record_count` records, back to back, filling the batch exactly |

The checksum deliberately excludes `magic`, `batch_length` and itself. A
corrupted length makes the checksum cover the wrong range and fail, and the
record parser independently requires the records to fill the declared length
exactly.

When the server appends a batch it overwrites `base_offset` and recomputes
`crc`; before doing so it verifies the producer's checksum, so corruption in
transit is rejected rather than re-sealed.

### Compressed batches

With compression `1` (zstd) the bytes from offset 64 to the end of the batch
are not records but:

| Size | Field | Rules |
| ---: | --- | --- |
| 4 | `uncompressed_length` | Byte length of the records once decompressed; at most the uncompressed limit below |
| n | zstd frame | Exactly one frame, which must declare its content size, equal to `uncompressed_length`, and fill the rest of the batch |

The checksum covers the compressed bytes, so storage and transfer never need
to decompress. A reader decompresses into a buffer of exactly
`uncompressed_length` bytes and rejects the batch (`corrupt_data` from disk,
the producer's error on publish) if the frame declares another size,
produces another size, or leaves bytes unused. The decompressed bytes are the
`record_count` records, laid out exactly as in an uncompressed batch. A
producer whose batch does not shrink sends it uncompressed.

### Record

| Size | Field | Rules |
| ---: | --- | --- |
| 4 | `record_length` | Bytes of this record after this field |
| 1 | `record_attributes` | bit 0: key present; other bits zero |
| 8 | `timestamp_ms` | Milliseconds since the Unix epoch, producer-supplied |
| 2 + n | key | Present only if bit 0 is set: u16 length then bytes |
| 2 | `header_count` | |
| … | headers | `header_count` × (u16 name length, name, u16 value length, value) |
| 4 + n | value | u32 length then bytes; may be empty |

Record *i* of a batch has offset `base_offset + i`.

### Limits

Default limits and hard caps (configuration may lower the defaults or raise
them up to the cap):

| Limit | Default | Hard cap |
| --- | ---: | ---: |
| Encoded batch size | 4 MiB | 64 MiB |
| Decompressed records of one batch | 16 MiB | 64 MiB |
| Records per batch | 10 000 | 1 000 000 |
| Value size | 1 MiB | 16 MiB |
| Key size | 4 KiB | 64 KiB − 1 |
| Headers per record | 32 | 1 024 |
| Header name | 256 B | 64 KiB − 1 |
| Header value | 4 KiB | 64 KiB − 1 |
| Key + headers per record ("metadata") | 16 KiB | 1 MiB |

Every declared length is checked against both the remaining input and the
applicable limit before it is used.

## Partition directory

```
<data-dir>/topics/<topic-id>/<partition-index>/
    00000000000000000000.log     segment, base offset 0
    00000000000000000000.idx     derived index for that segment (sealed only)
    00000000000000052311.log     next segment, base offset 52311 (active)
    00000000000000052311.ckp     recovery checkpoint for the active segment
```

`<topic-id>` is a decimal integer assigned by the catalog; topic names never
appear in paths. Segment file names are the base offset as 20 decimal digits.
Files ending in `.deleted` or `.tmp` are remnants of an interrupted retention
pass or atomic write and are removed at startup.

A file named `REPAIR` is the intent of a repair that has not finished
(`src/storage/repair_apply.hpp` documents its encoding: magic `RVRP`, version
1, the quarantine directory and every step, CRC-32C over the whole file). Its
presence makes recovery refuse the partition without touching any file; only
`rivet-admin repair --apply` removes it, after the last recorded step is
durable.

## Segment file (`.log`)

| Offset | Size | Field | Rules |
| ---: | ---: | --- | --- |
| 0 | 4 | `magic` | `0x47535652` (bytes `R V S G`) |
| 4 | 2 | `format_version` | `1` |
| 6 | 2 | `flags` | Bit 0 `follows_gap` (below); every other bit zero |
| 8 | 8 | `base_offset` | Must equal the value in the file name |
| 16 | 8 | `created_ms` | Wall-clock creation time (diagnostics, time-based rolling) |
| 24 | 4 | reserved | zero |
| 28 | 4 | `header_crc` | CRC-32C of bytes `[0, 28)` |
| 32 | … | batches | Back to back. Offsets are contiguous across batches |

`created_ms` records when the segment was created; a segment written by a
repair takes the creation time of the segment its batches came from.

**Offset gaps.** Offsets are contiguous within a segment, and normally each
segment starts at the offset where the previous one ends. The single
exception is a segment whose `follows_gap` flag is set: its base offset may be
greater than the end of the segment before it, and the offsets in between were
removed by an explicit repair (`rivet-admin repair`, ADR 0006). They are never
assigned again. A discontinuity without the flag, or a segment starting before
the previous one ends, is corruption and fails the partition. The flag means
nothing on the first segment of a partition (its predecessor, if any, was
removed by retention). A header with a flag bit this build does not know is
refused with `unsupported_format`, like an unknown version.

The last segment of a partition is **active** and receives appends; all
others are **sealed** and immutable. A segment is sealed when appending the
next batch would exceed `segment_bytes`, when the segment is older than
`segment_ms`, or when its relative offset range would exceed 2³²−1. Sealing
syncs the segment and writes its index before the next segment is created.

Positions within a segment are limited to 2³²−1 bytes; `segment_bytes` is
capped at 1 GiB.

## Index file (`.idx`)

The index is derived data. It accelerates offset and timestamp lookups and
recovery, and is rebuilt from the segment whenever it is missing, fails
validation, or disagrees with the log. It is never authoritative.

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 4 | `magic` = `0x58495652` (bytes `R V I X`) |
| 4 | 2 | `format_version` = `1` |
| 6 | 2 | `flags` = 0 |
| 8 | 8 | `base_offset` (must match the segment) |
| 16 | 4 | `entry_count` |
| 20 | 4 | `segment_size` — byte length of the segment when the index was written |
| 24 | 4 | `entries_crc` — CRC-32C of the entry array |
| 28 | 4 | `header_crc` — CRC-32C of bytes `[0, 28)` |
| 32 | 16 × n | entries |

Each entry is `u32 relative_offset, u32 position, i64 max_timestamp_ms`: the
batch whose base offset is `base_offset + relative_offset` starts at
`position`, and `max_timestamp_ms` is the largest timestamp in the segment up
to and including that batch. The first batch is always indexed; afterwards an
entry is added once at least `index_interval_bytes` (default 4 KiB) have been
appended since the previous entry. Entries are strictly increasing in both
offset and position.

An index is accepted only if both checksums match, `base_offset` matches,
`segment_size` equals the segment's current size, and every entry is
monotonic and lies within the segment. The index for the active segment lives
in memory and is rebuilt by the recovery scan.

## Recovery checkpoint file (`.ckp`)

Derived data for the active segment only (ADR 0007). `<base>.ckp` records a
prefix of segment `<base>` that was durable when the file was written and
what a recovery scan of that prefix produces, so startup scans from the
prefix's last index entry instead of the first batch:

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 4 | `magic` = `0x4B435652` (bytes `R V C K`) |
| 4 | 2 | `format_version` = `1` |
| 6 | 2 | `flags` = 0 |
| 8 | 8 | `base_offset` (must match the segment) |
| 16 | 8 | `durable_size`: bytes `[0, durable_size)` were durable; a batch boundary |
| 24 | 8 | `next_offset`: the offset after the last batch below `durable_size` |
| 32 | 4 + 16 × n | index entries below `durable_size`, as in the index file; the first indexes the first batch |
| … | 4 + 26 × m | producer batches below `next_offset`, in offset order: `u64 producer_id, u16 epoch, u32 base_sequence, u64 base_offset, u32 record_count` |
| … | 4 | CRC-32C of all preceding bytes |

A checkpoint that is missing, fails its checks, or belongs to a segment
that is not the active one is removed at startup and the segment scanned in
full. A valid checkpoint whose prefix the segment does not match (shorter,
damaged, or ending at another offset) fails the partition: those records
were durable. Tools never copy checkpoints into backups.

## Compatibility

Version 1 is the only version. Every versioned header is checked on open, and
an unknown version fails with `unsupported_format` naming the file. The data
directory contains a `FORMAT` marker (see the catalog format) that is
checked before any partition is opened, so a newer layout is refused as a
whole rather than file by file.

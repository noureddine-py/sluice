# Wire protocol

Status: normative for release 0.1. This document specifies the frame layer,
the response envelope, the Hello exchange, Goodbye, the message-type registry
and every message body. Code that disagrees with it is a defect in one of the
two; fix whichever is wrong and keep them in step.

"MUST", "MUST NOT", "SHOULD" and "MAY" are used in the RFC 2119 sense. The
*client* opens the connection (the SDK or a tool); the *server* is `rivetd`.

## 1. Why a custom framed protocol

Rivet speaks a small length-prefixed binary protocol over TCP (optionally
TLS) instead of HTTP/2 or gRPC.

* Record batches are already self-delimiting, checksummed binary. Publish
  validates the received batch and appends it as-is; fetch sends stored
  batches without re-encoding. A length-prefixed frame carries them with no
  transcoding and no per-record overhead.
* Every buffer on a request path must be bounded (`AGENTS.md`). With our own
  framing, the size check runs on a fixed 24-byte header before any payload
  memory is committed, and backpressure is "stop reading the socket".
* The dependency budget is one I/O library (Asio). gRPC would add protobuf,
  abseil and a second threading model.

The cost is that we own the specification, the codec, compatibility testing
and fuzzing. We keep that cost down with a fixed-size header, one codec path
(`ByteReader`/`ByteWriter`), strict validation with no lenient modes, and a
fuzz target on the frame decoder.

## 2. Encoding conventions

* Integers are **little-endian**: `u8`, `u16`, `u32`, `u64`, and the
  two's-complement `i64`.
* `bool`: a `u8` that is 0 or 1.
* `string16`: a `u16` byte length followed by that many bytes, with no
  terminator. Text is UTF-8 unless a field says otherwise; receivers do not
  validate UTF-8. Every string field states its maximum length.
* `name`: a `string16` of at most 200 bytes, used for topic and group names.
  Only the length is a wire rule; the name syntax (`delivery.md` section 14) is
  checked by the server.
* `bytes32`: a `u32` byte length followed by that many bytes.
* `optional<T>`: a `bool` presence flag, followed by a `T` only when it is 1.
* `list<T>`: a `u32` count followed by that many `T`. Every list states its
  maximum count. A receiver rejects a count above that maximum, or a count the
  remaining bytes could not hold, before it allocates anything.
* `set<T>`: a `list<T>` sorted in strictly ascending order of a stated key, so
  a set has exactly one encoding. Strings compare byte by byte.
* Enumerations are `u8` values numbered from 1. Zero is never valid, so a
  zeroed field cannot pass as a real value (for example, as a `durable`
  acknowledgement).
* There is no padding and no alignment.

### 2.1 Encoding rules and value rules

Every limit and constraint stated in this document is an **encoding rule**. A
body that breaks one is malformed: the receiver answers `protocol_error` and
closes the connection (section 9, rule 4). A sender's codec reports the same
rule as `invalid_argument` before anything is sent, so a well-behaved client
never trips it.

Rules defined by other contracts are **value rules**: name syntax, partition
counts, topic configuration ranges, session timeouts and membership limits.
The server checks them and fails only the request, with the code that contract
specifies. The connection stays open. That is why some lists have a wire
maximum above the corresponding policy limit; JoinGroup's topic list is one.

## 3. Connection lifecycle

1. The client connects and, where configured, completes TLS. Framing starts
   with the first byte after that.
2. The client sends **Hello** (section 8) as its first frame and sends nothing
   else until the Hello response arrives.
3. When the server requires authentication, the client sends
   **Authenticate**. Until it succeeds, the server answers every other request
   with `unauthenticated` and keeps the connection open.
4. The client sends requests, optionally pipelined (section 6).
5. A client ends the connection by closing it. The server ends a connection by
   sending **Goodbye** (section 7.2) and then closing, unless the transport
   has already failed.

The server closes a connection that does not complete the Hello exchange
within its handshake timeout.

## 4. Frame format

Every message is one frame: a fixed **24-byte header** followed by
`payload_size` bytes of payload.

| Offset | Size | Field | Rules |
| --- | --- | --- | --- |
| 0 | 4 | `magic` | The bytes `52 49 56 54` (`"RIVT"`). |
| 4 | 2 | `version` | Frame version. This document defines version `1`. |
| 6 | 2 | `type` | Message type (section 10). Not validated by the frame layer. |
| 8 | 4 | `flags` | Section 4.1. |
| 12 | 4 | `payload_size` | Number of payload bytes after the header. At most the receiver's limit (section 5). Zero is valid. |
| 16 | 8 | `correlation_id` | Section 6. |

### 4.1 Flags

| Bit | Name | Meaning |
| --- | --- | --- |
| 0 | `response` | Set on every frame the server sends; clear on every frame a client sends. |
| 1–31 | — | Reserved. MUST be zero. |

A receiver rejects a frame that has a reserved bit set. A future flag may
change how the payload must be read (compression, for example), so ignoring
one is unsafe. New flags are introduced only by a new protocol version, and a
sender sets them only on a connection that negotiated that version.

### 4.2 Header validation

A receiver validates each header in this order and reports the first failure:

| Step | Check | Error code |
| --- | --- | --- |
| 1 | `magic` is `"RIVT"` | `protocol_error` |
| 2 | `version` is a frame version the receiver implements (`1`) | `unsupported_version` |
| 3 | No reserved flag bit is set | `protocol_error` |
| 4 | `payload_size` is at most the receiver's payload limit | `resource_exhausted` |

Every one of these failures is fatal to the connection. After a bad header the
receiver can no longer trust that the stream is aligned on frame boundaries.

A receiver MAY fail as soon as the bytes received so far prove the header
invalid. Rivet's decoder rejects a wrong magic byte or version as soon as it
arrives, so a peer speaking another protocol, such as an HTTP request or a TLS
ClientHello sent to a plaintext port, is refused at once rather than after a
full header or a timeout.

A stream that ends part-way through a frame is a truncated frame. The receiver
discards the partial frame and treats the connection as lost.

### 4.3 Example

A Hello request with correlation id 1, offering protocol versions 1..1, a
16 MiB payload limit and client name `example`:

```text
header   52 49 56 54  01 00  01 00  00 00 00 00  11 00 00 00  01 00 00 00 00 00 00 00
         magic        ver    type   flags        size=17      correlation_id=1
payload  01 00  01 00  00 00 00 01  07 00 65 78 61 6d 70 6c 65
         min    max    max_payload  client_name="example"
```

The successful response (response flag set, same type and correlation id,
16 MiB limit, 64 requests in flight):

```text
header   52 49 56 54  01 00  01 00  01 00 00 00  0e 00 00 00  01 00 00 00 00 00 00 00
payload  00 00  00 00  01 00  00 00 00 01  40 00 00 00
         ok     msg="" version max_payload max_in_flight=64
```

Both examples are checked byte for byte in
`tests/unit/protocol/hello_test.cpp`.

## 5. Limits

| Limit | Value |
| --- | --- |
| Header size | 24 bytes |
| Hard maximum payload | 64 MiB (67,108,864 bytes). No peer accepts or advertises more. |
| Payload limit before the Hello exchange completes | 64 KiB (65,536 bytes), in both directions |
| Advertised payload limit | 64 KiB to 64 MiB. Default 16 MiB for both server and SDK. |
| Error message | 4,096 bytes |
| `client_name` | 64 bytes |
| Requests in flight per connection | Advertised by the server; at least 1 |

Payload limits apply per frame and per direction. In Hello each peer
advertises `max_payload_size`, the largest payload it will **accept**. Once
the Hello response has been sent or received:

* A sender MUST NOT send a payload larger than the limit its peer advertised.
  The SDK fails an oversized request locally, before anything is sent. The
  server sizes fetch responses to the client's limit.
* A receiver enforces the limit it advertised. A larger declared
  `payload_size` is a fatal `resource_exhausted` error. It is detected from
  the header, before any payload memory is allocated.

The 64 KiB pre-Hello limit means a peer that has not even negotiated can make
the server hold at most 64 KiB for its connection. Inbound buffering per
connection is bounded by the header size plus the receiver's own limit, and
payload memory is committed as bytes arrive, not when they are declared.

## 6. Requests, responses and pipelining

* Every frame a client sends is a request. Every request receives exactly one
  response unless the connection is lost first. In that case the client does
  not know the outcome (`docs/contracts/delivery.md` section 6).
* A response has its request's `type` and `correlation_id`, with the
  `response` flag set.
* `correlation_id` is chosen by the client. It MUST NOT be 0, and it MUST NOT
  equal the id of another request on the same connection that is still
  waiting for a response. The SDK numbers requests 1, 2, 3, ... on each
  connection. Id 0 marks an unsolicited server frame (Goodbye).
* **Pipelining.** After the Hello exchange a client MAY send more requests
  without waiting for responses. The server MAY complete them in any order, so
  responses MAY arrive in any order; the client matches them by
  `correlation_id`. One ordering rule always holds: Publish requests sent on
  one connection to the same partition are appended in the order they were
  received (`delivery.md` section 2). Message-specific ordering rules are
  specified with their bodies.
* **In-flight bound.** The Hello response advertises
  `max_in_flight_requests`. A client SHOULD NOT have more than that many
  requests outstanding. If it does, the server stops reading from the
  connection until responses complete. Excess requests are delayed by TCP
  backpressure. They are never dropped or failed.

A client that receives a frame without the `response` flag, a response
with an unknown `correlation_id`, or a response whose `type` differs from its
request's has hit a protocol violation. It closes the connection, and every
request still waiting for a response on it has an unknown outcome.

## 7. Response envelope and Goodbye

### 7.1 Response envelope

Every response payload starts with the envelope:

| Field | Type | Rules |
| --- | --- | --- |
| `error_code` | `u16` | An `ErrorCode` value (`include/rivet/error.hpp`); `0` is `ok`. |
| `message` | `string16` | At most 4,096 bytes. Empty when `error_code` is `ok`. For humans; not to be parsed. |
| body | — | Present **only** when `error_code` is `ok`. Its layout is defined by the message type. |

When `error_code` is not `ok`, the payload ends after `message`; any trailing
byte makes the envelope malformed. Request payloads have no envelope: they
consist of the body alone.

* Error code values are frozen. A receiver keeps an unknown value as-is and
  handles it like `internal`.
* The client-side codes (`connection_lost`, `outcome_unknown`, `not_sent`) are
  never sent.
* A sender truncates a message longer than 4,096 bytes at a UTF-8 code point
  boundary. Messages never contain credentials.

### 7.2 Goodbye

Goodbye is the only unsolicited frame. The server sends it with type 3, the
`response` flag set, `correlation_id` 0, and a payload that is an envelope
with a non-`ok` code and no body. After a Goodbye the server sends nothing
more and closes the connection. It is sent:

* when the server detects a fatal protocol violation (section 11), with that
  violation's code;
* on orderly shutdown, with `unavailable`. The server first completes or fails
  the connection's in-flight requests, up to its drain deadline.

A client never sends Goodbye. A request still waiting for a response when
Goodbye arrives has an unknown outcome.

## 8. Hello

Hello negotiates the protocol version and each peer's payload limit. It is
type 1 and is valid only as the first frame of a connection.

Request body:

| Field | Type | Rules |
| --- | --- | --- |
| `min_version` | `u16` | Lowest protocol version the client speaks; at least 1. |
| `max_version` | `u16` | Highest protocol version the client speaks; at least `min_version`. |
| `max_payload_size` | `u32` | Largest response payload the client accepts; 65,536 to 67,108,864. |
| `client_name` | `string16` | Client software identification for server logs. At most 64 bytes of printable ASCII (`0x20`–`0x7e`), so it can be logged verbatim. May be empty. |

Server behaviour:

1. A connection whose first frame is not Hello, or that sends a second Hello,
   gets Goodbye with `protocol_error`.
2. A malformed or out-of-range body is answered with a Hello response carrying
   `protocol_error`, and the connection is then closed.
3. The protocol version is the highest version that is in both the client's
   range and the server's supported range. If the ranges do not overlap, the
   server sends a Hello response with `unsupported_version`, whose message
   names both ranges, and then closes the connection.
4. Otherwise the response is `ok` with this body:

| Field | Type | Rules |
| --- | --- | --- |
| `version` | `u16` | The selected protocol version; within the client's range. |
| `max_payload_size` | `u32` | Largest request payload the server accepts; 65,536 to 67,108,864. |
| `max_in_flight_requests` | `u32` | At least 1 (section 6). |

The client checks the response body against the same rules, including that
`version` is within the range it offered. A violation is a protocol error and
the client closes the connection.

Protocol version 1 is the protocol this document defines.

## 9. Compatibility

Rivet has two version numbers:

* The **frame version** is the header's `version` field. It covers the header
  layout and the response envelope, and it is not negotiated. Bytes 0–5
  (`magic` and `version`) keep their position and meaning in every future
  frame version, so any receiver can recognise a frame it cannot read. A
  server that receives an unsupported frame version sends Goodbye with
  `unsupported_version` in frame version 1 and closes the connection.
* The **protocol version** is negotiated in Hello. It covers message types,
  flags and message bodies.

Rules:

1. A sender uses only the message types, flags and body fields defined by the
   negotiated protocol version.
2. **Unknown message type.** The server answers with `unsupported` (same type
   and correlation id, envelope only), skips the payload using
   `payload_size`, and keeps the connection. Type 0 is never assigned and is
   handled the same way. The frame layer does not reject unknown types; this
   is a dispatcher decision.
3. **Unknown flag bits** are fatal (section 4.1).
4. **Bodies are exact.** A body with a missing field, a length prefix above
   its limit, trailing bytes, or any other broken encoding rule
   (section 2.1) is malformed. The server answers it with
   `protocol_error` and closes the connection (section 11). New fields require
   a new protocol version; there are no optional trailing fields. Once the
   version is negotiated both sides know the exact schema, so tolerating extra
   bytes would only hide encoder bugs.
5. **Unknown error codes** are kept as-is and handled like `internal`
   (section 7.1).
6. Message type values and error codes are never renumbered or reused. A
   retired value stays reserved.
7. A server supports a contiguous range of protocol versions. Dropping the
   oldest one is a breaking change and is listed in the release notes.
8. **Until 0.1 is released**, version 1 is still being defined. It may gain
   message types, but never fields in an existing body. A server built
   before a type was added answers it with `unsupported` (rule 2), and no
   client sends a type it does not know. InitProducer (23),
   AlterTopicConfig (14), DescribeGroup (35) and CreatePartitions (15)
   were added this way. From the 0.1 release on, version 1 is fixed, and
   any change needs a new version.

## 10. Message types

Values are stable. Gaps are reserved for growth within each group.

| Value | Name | Sent by | Before authentication | Body |
| --- | --- | --- | --- | --- |
| 0 | — | — | — | Never assigned. |
| 1 | Hello | client | Yes; must be first | Section 8 |
| 2 | Authenticate | client | Yes | Section 12.1 |
| 3 | Goodbye | server (unsolicited) | — | Section 7.2 |
| 10 | CreateTopic | client | No | Section 12.2 |
| 11 | DeleteTopic | client | No | Section 12.2 |
| 12 | DescribeTopic | client | No | Section 12.2 |
| 13 | ListTopics | client | No | Section 12.2 |
| 14 | AlterTopicConfig | client | No | Section 12.2 |
| 15 | CreatePartitions | client | No | Section 12.2 |
| 20 | Publish | client | No | Section 12.3 |
| 21 | Fetch | client | No | Section 12.3 |
| 22 | ListOffsets | client | No | Section 12.3 |
| 23 | InitProducer | client | No | Section 12.3 |
| 30 | JoinGroup | client | No | Section 12.4 |
| 31 | Heartbeat | client | No | Section 12.4 |
| 32 | CommitOffsets | client | No | Section 12.4 |
| 33 | FetchCommittedOffsets | client | No | Section 12.4 |
| 34 | LeaveGroup | client | No | Section 12.4 |
| 35 | DescribeGroup | client | No | Section 12.4 |
| 40 | ServerStatus | client | No | Section 12.5 |

## 11. Error handling summary

The server applies these checks in the order listed:

| Condition | Detected by | Server sends | Connection |
| --- | --- | --- | --- |
| Wrong magic | frame decoder | Goodbye `protocol_error` | closed |
| Unsupported frame version | frame decoder | Goodbye `unsupported_version` | closed |
| Reserved flag bit set | frame decoder | Goodbye `protocol_error` | closed |
| `payload_size` above the server's limit | frame decoder | Goodbye `resource_exhausted` | closed |
| Stream ends inside a frame | frame decoder | nothing | closed |
| `response` flag set, `correlation_id` 0, or id already in flight | session | Goodbye `protocol_error` | closed |
| First frame is not Hello, or a second Hello | session | Goodbye `protocol_error` | closed |
| Malformed or out-of-range Hello | session | Hello response `protocol_error` | closed |
| No common protocol version | session | Hello response `unsupported_version` | closed |
| Unknown message type | dispatcher | response `unsupported` | kept |
| Not authenticated | dispatcher | response `unauthenticated` | kept |
| Not authorized (section 12.1) | dispatcher | response `permission_denied` | kept |
| Publish over its principal's or its topic's quota, beyond the longest delay (a fetch over its quota is delayed instead) | dispatcher, after authorization | response `throttled` | kept |
| Malformed body (section 9 rule 4) | handler | response `protocol_error` | closed |
| Publish batch fails validation (section 12.3) | handler | response with the validation's code | kept |
| A semantically invalid request (bad topic name, unknown topic, ...) | handler | response with the request's error code | kept |
| Orderly shutdown | server | Goodbye `unavailable` | closed |

"Malformed" means the body breaks this document's encoding rules. A
well-formed body with unacceptable values is a request-level error and does
not affect the connection.

## 12. Message bodies

Each subsection gives the request body and the body of a successful
response, in field order. Field types and the meaning of `name`, `optional`,
`list` and `set` are defined in section 2. Every limit stated here is an
encoding rule (section 2.1). A failed request's response carries only the
envelope (section 7.1).

Error responses never carry a body. Some contracts say an error "reports" a
value: `offset_out_of_range` reports the log start offset and high watermark
(`delivery.md` section 11), and `rebalance_required` reports the current
generation (`consumer-groups.md` section 3). In those cases the value appears
in the error message for people to read, and clients obtain it
programmatically with ListOffsets or JoinGroup.

### 12.1 Authenticate (type 2)

Request:

| Field | Type | Rules |
| --- | --- | --- |
| `mechanism` | `string16` | At most 32 bytes. `token` is the only mechanism in release 0.1. |
| `credential` | `bytes32` | At most 1,024 bytes. Secret: never logged and never echoed in an error message. |

Response:

| Field | Type | Rules |
| --- | --- | --- |
| `principal` | `string16` | At most 256 bytes. The identity the credential authenticated. |

A mechanism the server does not offer fails with `unsupported`. A credential
it does not accept fails with `unauthenticated`: "credential expired" for a
token past its expiry, and "invalid credential" for every other rejection, so
that unknown and revoked tokens look the same. Both keep the connection open
until `security.max_authentication_failures` attempts have failed (default 5);
the server then sends Goodbye `unauthenticated` and closes. A second
Authenticate on an authenticated connection fails with `invalid_argument`.
A principal at its connection cap gets `resource_exhausted`, and the
connection closes.

Once authenticated, every request is checked against the principal's
grants before anything else happens, and fails with `permission_denied` if a
grant is missing. That answer is the same whether or not the named resource
exists. `docs/security/threat-model.md` section 6 lists what each request
needs.

### 12.2 Topic administration

These messages name topics by `name`. The server maps the wire
configuration below to the catalog's (`metadata.md`) and checks its value
rules: name syntax, partition count, and configuration ranges, all failing
with `invalid_argument`.

**Topic configuration** (effective values):

| Field | Type | Rules |
| --- | --- | --- |
| `durability` | `u8` enum | 1 `fsync`, 2 `os-buffered` (`delivery.md` section 4). |
| `retention_ms` | `i64` | -1 (unlimited) or positive. |
| `retention_bytes` | `i64` | -1 (unlimited) or positive. |
| `segment_bytes` | `u64` | |
| `segment_ms` | `i64` | |
| `max_batch_bytes` | `u32` | |

**Configuration overrides** are the same six fields in the same order, each
an `optional`. An absent field takes the server's default.

**Topic description**, the response body of CreateTopic and DescribeTopic:

| Field | Type | Rules |
| --- | --- | --- |
| `topic_id` | `u64` | Informational; requests always use names. |
| `name` | `name` | |
| `config` | topic configuration | The effective configuration. |
| `partitions` | `list<partition status>` | At most 1,024. Entry *i* describes partition *i*. |

Partition status:

| Field | Type | Rules |
| --- | --- | --- |
| `index` | `u32` | Equal to the entry's position in the list. |
| `log_start_offset` | `u64` | At most `high_watermark`. |
| `high_watermark` | `u64` | |
| `state` | `u8` enum | 1 `healthy`, 2 `failed` (`delivery.md` section 10). |
| `size_bytes` | `u64` | Bytes on disk. |

**CreateTopic (type 10).** Request: `name` (`name`), `partitions` (`u32`),
`config` (configuration overrides). Response: topic description.

**DeleteTopic (type 11).** Request: `name` (`name`). Response: empty body.

**AlterTopicConfig (type 14).** Request: `name` (`name`), `config`
(configuration overrides). Response: topic description, with the new
configuration. A present field replaces the topic's value; an absent one
keeps it. Value rules, each failing with `invalid_argument`: at least one
field is present; `durability` and `segment_bytes`, which are fixed at
creation, are absent or equal to the current values; the resulting
configuration passes the same range checks as at creation. The change is
durable (journaled) before the response, and retention changes apply to the
running partitions at once.

**CreatePartitions (type 15).** Request: `name` (`name`), `partitions`
(`u32`), the new partition count. Response: topic description, with every
partition. Value rules, each failing with `invalid_argument`: `partitions`
is larger than the current count and at most 1024. The growth is durable
(journaled) before the response, and the new partitions take requests as
soon as it arrives. Groups subscribed to the topic start a new generation
(`delivery.md` §14).

**DescribeTopic (type 12).** Request: `name` (`name`). Response: topic
description.

**ListTopics (type 13).** Request:

| Field | Type | Rules |
| --- | --- | --- |
| `prefix` | `string16` | At most 200 bytes. Only names that start with it; empty matches every name. |
| `start_after` | `string16` | At most 200 bytes. Only names that sort after it; empty starts at the beginning. |

Response:

| Field | Type | Rules |
| --- | --- | --- |
| `more` | `bool` | More names match after the last one listed. Only when `topics` is not empty. |
| `topics` | `set<topic summary>` by `name` | At most 10,000. |

A topic summary is `name` (`name`), `topic_id` (`u64`), `partitions`
(`u32`). To page through a larger listing, repeat the request with
`start_after` set to the last name received until `more` is 0.

### 12.3 Publish, Fetch, ListOffsets and InitProducer

Each request names one partition with `topic` (`name`) and `partition`
(`u32`). An unknown topic or partition fails with `unknown_topic` or
`unknown_partition`.

**Publish (type 20).** Request:

| Field | Type | Rules |
| --- | --- | --- |
| `topic` | `name` | |
| `partition` | `u32` | |
| `batch` | `bytes32` | One record batch (`storage-format.md`); not empty. The frame bounds its size. The codec checks only that it is present. |

Response:

| Field | Type | Rules |
| --- | --- | --- |
| `base_offset` | `u64` | Record *i* of the batch has offset `base_offset + i`. |
| `record_count` | `u32` | At least 1; `base_offset + record_count` does not overflow. |
| `ack_level` | `u8` enum | The level reached: 1 `written`, 2 `durable` (`delivery.md` section 4). |

The server validates the batch with `record::validate_batch` before anything
changes (`delivery.md` section 5). A batch that fails fails only its request,
with the code the validation reports: `protocol_error` for a malformed or
corrupt batch, `record_too_large` for a limit, `unsupported_format` for an
unknown batch version. The batch's own framing is independent of the stream's,
so the connection stays open.

**Fetch (type 21).** Request:

| Field | Type | Rules |
| --- | --- | --- |
| `topic` | `name` | |
| `partition` | `u32` | |
| `offset` | `u64` | The first offset wanted. |
| `max_bytes` | `u32` | Byte budget for the batches (`delivery.md` section 11). |
| `max_wait_ms` | `u32` | At most 30,000. How long to wait when `offset` equals the high watermark. |

Response:

| Field | Type | Rules |
| --- | --- | --- |
| `log_start_offset` | `u64` | At most `high_watermark`. |
| `high_watermark` | `u64` | |
| `batches` | `bytes32` | Whole batches, concatenated; may be empty. The first batch may begin before `offset`, and the client skips the records before it. |

A fetch outside `[log_start_offset, high_watermark]` fails with
`offset_out_of_range`. The client learns the current bounds with
ListOffsets.

**ListOffsets (type 22).** Request:

| Field | Type | Rules |
| --- | --- | --- |
| `topic` | `name` | |
| `partition` | `u32` | |
| `query` | `u8` enum | 1 `earliest` (log start offset), 2 `latest` (high watermark), 3 `timestamp`. |
| `timestamp_ms` | `i64` | Present only when `query` is 3. |

Response:

| Field | Type | Rules |
| --- | --- | --- |
| `offset` | `optional<u64>` | The answer. Absent only when no visible record has a timestamp at or after `timestamp_ms`. |
| `log_start_offset` | `u64` | At most `high_watermark`. |
| `high_watermark` | `u64` | |

`log_start_offset` and `high_watermark` come from one snapshot of the
partition. `offset` may come from a different one, so a receiver does not
check it against them.

**InitProducer (type 23).** The request body is empty. It obtains the
identity a deduplicating producer stamps on its batches (`delivery.md`
section 7).

Response:

| Field | Type | Rules |
| --- | --- | --- |
| `producer_id` | `u64` | Not 0. Unique across server restarts. |
| `producer_epoch` | `u16` | |

The producer then publishes batches carrying `(producer_id, producer_epoch,
sequence)`, with the sequence starting at 0 and increasing by one per batch
per partition (`delivery.md` section 7). A retried batch whose sequence the partition still remembers is
acknowledged with its original offsets and is not appended again. The other
outcomes, including `unknown_producer`, are defined by `delivery.md`
section 7.

### 12.4 Consumer groups

Semantics are in `consumer-groups.md`. Groups and topics are named with
`name`. `member_id` is a `string16` of at most 64 bytes. The coordinator
checks its value rules (session timeout range, membership and subscription
limits, fencing) and fails the request with the codes that contract gives.

**JoinGroup (type 30).** Request:

| Field | Type | Rules |
| --- | --- | --- |
| `group` | `name` | |
| `member_id` | `string16` | At most 64 bytes; empty to join as a new member. |
| `session_timeout_ms` | `u32` | The requested lease. |
| `topics` | `set<name>` | At most 1,000. The coordinator's limit of 100 applies first and fails with `resource_exhausted`. |

Response:

| Field | Type | Rules |
| --- | --- | --- |
| `member_id` | `string16` | 1 to 64 bytes. |
| `generation` | `u64` | Not 0, which only manual commits use. |
| `session_timeout_ms` | `u32` | The lease granted. |
| `assignment` | `set<topic assignment>` by `topic` | At most 1,000. |

A topic assignment is `topic` (`name`) followed by `partitions`, a
`set<u32>` of at most 1,024 partition indexes. It may be empty.

**Heartbeat (type 31).** Request: `group` (`name`), `member_id`, `generation`
(`u64`). Response: empty body.

**CommitOffsets (type 32).** Request:

| Field | Type | Rules |
| --- | --- | --- |
| `group` | `name` | |
| `member_id` | `string16` | At most 64 bytes. Empty, with `generation` 0, for a manual commit. |
| `generation` | `u64` | |
| `entries` | `set<commit entry>` by (`topic`, `partition`) | At most 10,000. |

A commit entry is `topic` (`name`), `partition` (`u32`), `offset` (`u64`,
the next offset to read) and `metadata` (`string16` of at most 1,024 bytes,
opaque to the server). Response: empty body. A rejected commit changes
nothing (`consumer-groups.md` section 4).

**FetchCommittedOffsets (type 33).** Request: `group` (`name`) and
`partitions`, a `set` of (`topic` `name`, `partition` `u32`) by (`topic`,
`partition`) with at most 10,000 entries. An empty set asks for every
position the group has committed; if there are more than 10,000, the
request fails with `resource_exhausted` and the client must name the
partitions it wants.

Response: `entries`, a `set` by (`topic`, `partition`) of at most 10,000:

| Field | Type | Rules |
| --- | --- | --- |
| `topic` | `name` | |
| `partition` | `u32` | |
| `offset` | `optional<u64>` | Absent if the group has never committed this partition. |
| `metadata` | `string16` | At most 1,024 bytes; empty when `offset` is absent. |

**LeaveGroup (type 34).** Request: `group` (`name`), `member_id`. Response:
empty body.

**DescribeGroup (type 35).** Request: `group` (`name`). Response:

| Field | Type | Rules |
| --- | --- | --- |
| `generation` | `u64` | The current generation; 0 while the group has no members. |
| `members` | `set<member>` by `member_id` | At most 10,000. A larger group fails with `resource_exhausted`. |
| `positions` | `set<position>` by (`topic`, `partition`) | At most 10,000, else `resource_exhausted`. |

A member is `member_id` (`string16`, 1 to 64 bytes), `lease_remaining_ms`
(`u32`), `topics` (`set<name>` of at most 1,000, its subscription) and
`assignment` (`set<topic assignment>` by `topic`, at most 1,000, as in
JoinGroup).

A position describes each partition that a member is assigned in the
current generation or that the group has a committed position for:

| Field | Type | Rules |
| --- | --- | --- |
| `topic` | `name` | |
| `partition` | `u32` | |
| `committed` | `optional<u64>` | The committed position (the next offset to read); absent if never committed. |
| `metadata` | `string16` | At most 1,024 bytes; empty when `committed` is absent. |
| `high_watermark` | `u64` | |
| `lag` | `optional<u64>` | `high_watermark - committed`; present exactly when `committed` is. |

Each topic's high watermarks come from one snapshot. Partitions of topics
that no longer exist, or that the principal may not describe, are left
out. A group with neither members nor committed positions fails with
`not_found`.

### 12.5 ServerStatus (type 40)

The request body is empty.

Response:

| Field | Type | Rules |
| --- | --- | --- |
| `server_version` | `string16` | At most 64 bytes, for example `rivetd 0.1.0`. |
| `incarnation` | `u64` | The server incarnation (`metadata.md`). |
| `uptime_ms` | `u64` | Milliseconds since the server started. |
| `ready` | `bool` | Whether the server reports ready. |
| `not_ready_reasons` | `list<string16>` | At most 64 entries of at most 256 bytes each. Empty exactly when `ready` is 1. |

## 13. Implementation

| File | Contents |
| --- | --- |
| `src/protocol/frame.hpp` | Constants, `MessageType`, `FrameFlags`, `FrameHeader`, the header codec and `encode_frame`. |
| `src/protocol/frame_decoder.hpp` | `FrameDecoder`: incremental, bounded reassembly of frames from a byte stream. |
| `src/protocol/envelope.hpp` | Response envelope codec (section 7). |
| `src/protocol/body_codec.hpp` | Field encodings of section 2 and the codec shape every message body follows. |
| `src/protocol/hello.hpp` | Hello codecs and version negotiation (section 8). |
| `src/protocol/auth_messages.hpp` | Authenticate (section 12.1). |
| `src/protocol/topic_messages.hpp` | Topic administration (section 12.2). |
| `src/protocol/partition_messages.hpp` | Publish, Fetch and ListOffsets (section 12.3). |
| `src/protocol/producer_messages.hpp` | InitProducer (section 12.3). |
| `src/protocol/group_messages.hpp` | Consumer groups (section 12.4). |
| `src/protocol/status_messages.hpp` | ServerStatus (section 12.5). |

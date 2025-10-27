# rivetd configuration reference

Generated from the option schema in `src/config/settings.cpp` by
`rivetd --print-config-reference`; `tests/unit/config` fails if this file
is out of date.

Syntax: `[section]` headers and `key = value` lines; `#` starts a comment.
Sizes take `B`, `KiB`, `MiB`, `GiB`; durations take `ms`, `s`, `m`, `h`,
`d`. Unknown keys are rejected.

## [server]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `listen_address` | string | `127.0.0.1` |  | Address to listen on. Anything other than a loopback address requires TLS, or allow_insecure_remote = true. |
| `port` | integer | `7400` | 0 – 65535 | TCP port. 0 picks a free port (useful for tests; the chosen port is logged). |
| `io_threads` | integer | `2` | 1 – 256 | Threads running network I/O and request dispatch. |
| `max_connections` | integer | `1024` | 1 – 100000 | Connections accepted at once; excess connections are refused. |
| `max_in_flight_requests` | integer | `64` | 1 – 4096 | Outstanding requests per connection. Beyond this the server stops reading the connection until responses complete. |
| `max_payload_size` | size | `16MiB` | 64KiB – 64MiB | Largest request payload accepted, advertised to clients in Hello. |
| `outbound_queue_bytes` | size | `32MiB` | 64KiB – 1GiB | Response bytes queued per connection before the server stops reading from it (bounds memory used by slow consumers). |
| `handshake_timeout` | duration | `10s` | 100ms – 5m | Time a new connection has to complete Hello. |
| `idle_timeout` | duration | `5m` | 1s – 1d | A connection with no request in flight and no traffic for this long is closed. |
| `drain_timeout` | duration | `10s` | 0ms – 5m | How long orderly shutdown waits for in-flight requests. |
| `allow_insecure_remote` | bool | `false` |  | Permit plaintext connections on a non-loopback address. Development only; never a supported production configuration. |

## [storage]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `data_dir` | string | (required) |  | Data directory. Required. Must be on a local Linux filesystem (ext4 or XFS). |
| `create_data_dir` | bool | `false` |  | Initialise data_dir if it does not exist or is empty. |
| `storage_threads` | integer | `4` | 1 – 256 | Threads for blocking disk work (appends, syncs, reads, retention). |
| `os_buffered_sync_interval` | duration | `1s` | 10ms – 1h | Background sync period for os-buffered topics: their maximum loss window on an OS crash. |
| `maintenance_interval` | duration | `10s` | 100ms – 1h | How often segment rolling and retention run. |
| `snapshot_after_bytes` | size | `8MiB` | 64KiB – 1GiB | Metadata-log volume after which the catalog snapshots and compacts. |
| `max_pending_appends_per_partition` | integer | `1024` | 1 – 1000000 | Appends queued per partition before publishes fail with resource_exhausted. |
| `max_pending_bytes_per_partition` | size | `128MiB` | 1MiB – 16GiB | Batch bytes queued per partition before publishes fail with resource_exhausted. |

## [topic_defaults]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `durability` | enum | `fsync` | fsync/os-buffered | Acknowledgement level for topics created without one (delivery.md section 4). |
| `retention` | duration | `7d` | 0ms – 3650d | Time-based retention for new topics; 0 keeps data indefinitely. |
| `retention_bytes` | size | `0` | 0 – 1048576GiB | Size-based retention per partition for new topics; 0 means unlimited. |
| `segment_bytes` | size | `64MiB` | 1MiB – 1GiB | Segment size for new topics. |
| `segment_age` | duration | `7d` | 1m – 3650d | Age after which an active segment is rolled, for new topics. |
| `max_batch_bytes` | size | `4MiB` | 1KiB – 64MiB | Largest accepted batch for new topics. |

## [limits]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `max_record_value_bytes` | size | `1MiB` | 1 – 16MiB | Largest record value. |
| `max_record_key_bytes` | size | `4KiB` | 1 – 65535 | Largest record key. |
| `max_headers_per_record` | integer | `32` | 1 – 1024 | Most headers on one record. |
| `max_record_metadata_bytes` | size | `16KiB` | 1 – 1MiB | Largest key plus headers on one record. |
| `max_records_per_batch` | integer | `10000` | 1 – 1000000 | Most records in one batch. |
| `max_fetch_wait` | duration | `30s` | 0ms – 30s | Longest a fetch may wait for data (requests asking for more are capped). |

## [groups]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `min_session_timeout` | duration | `1s` | 100ms – 5m | Shortest session timeout a member may request. |
| `max_session_timeout` | duration | `5m` | 100ms – 1h | Longest session timeout a member may request. |
| `max_members_per_group` | integer | `1000` | 1 – 100000 | Members per consumer group. |
| `max_groups` | integer | `10000` | 1 – 1000000 | Consumer groups with live members. |

## [log]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `level` | enum | `info` | debug/info/warn/error | Minimum level written to stderr. |

## [metrics]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `enabled` | bool | `true` |  | Serve /metrics, /livez and /readyz over HTTP. |
| `listen_address` | string | `127.0.0.1` |  | Address for the operational HTTP endpoint. It has no authentication; keep it on loopback or a management network. |
| `port` | integer | `7401` | 0 – 65535 | Port for the operational HTTP endpoint; 0 picks a free port. |

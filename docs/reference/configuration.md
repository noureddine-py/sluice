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
| `listen_address` | string | `127.0.0.1` |  | Address to listen on. Anything other than a loopback address requires TLS and require_authentication, or allow_insecure_remote = true. |
| `port` | integer | `7480` | 0 – 65535 | TCP port. 0 picks a free port (useful for tests; the chosen port is logged). |
| `io_threads` | integer | `2` | 1 – 256 | Threads running network I/O and request dispatch. |
| `max_connections` | integer | `1024` | 1 – 100000 | Connections accepted at once; excess connections are refused. |
| `max_in_flight_requests` | integer | `32` | 1 – 4096 | Outstanding requests per connection. Beyond this the server stops reading the connection until responses complete. |
| `max_payload_size` | size | `16MiB` | 64KiB – 64MiB | Largest request payload accepted, advertised to clients in Hello. |
| `outbound_queue_bytes` | size | `8MiB` | 64KiB – 1GiB | Response bytes queued per connection before the server stops reading from it (bounds memory used by slow consumers). |
| `handshake_timeout` | duration | `10s` | 100ms – 5m | Time a new connection has to complete Hello. |
| `idle_timeout` | duration | `10m` | 1s – 1d | A connection with no request in flight and no traffic for this long is closed. |
| `drain_timeout` | duration | `5s` | 0ms – 5m | How long orderly shutdown waits for in-flight requests. |
| `allow_insecure_remote` | bool | `false` |  | Permit a non-loopback listener without TLS or without authentication. Development only; never a supported production configuration. |

## [storage]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `data_dir` | string | (required) |  | Data directory. Required. Must be on a local Linux filesystem (ext4 or XFS). |
| `create_data_dir` | bool | `false` |  | Initialise data_dir if it does not exist or is empty. |
| `storage_threads` | integer | `4` | 1 – 256 | Threads for blocking disk work (appends, syncs, reads, retention). |
| `os_buffered_sync_interval` | duration | `1s` | 10ms – 1h | Background sync period for os-buffered topics: their maximum loss window on an OS crash. |
| `maintenance_interval` | duration | `10s` | 100ms – 1h | How often segment rolling and retention run. |
| `recovery_checkpoint_bytes` | size | `8MiB` | 0 – 1GiB | Durable bytes appended to a partition's active segment between recovery checkpoints, which bound how much of it startup scans after a crash (checked every maintenance_interval; also written on shutdown). 0 disables them. |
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

## [security]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `require_authentication` | bool | `false` |  | Require every connection to authenticate with a token and check each request against the ACL file. When false the server runs in development mode: every client acts as 'anonymous' with full access, and the startup log says so. |
| `credentials_file` | string | (none) |  | File of SHA-256 token digests per principal (rivetd --generate-credential prints entries). Required with require_authentication; reread on SIGHUP. |
| `acl_file` | string | (none) |  | File granting operations on topics, groups and the cluster per principal; anything not granted is denied. Required with require_authentication; reread on SIGHUP. |
| `tls_certificate_file` | string | (none) |  | PEM certificate chain (server certificate first). With tls_private_key_file, clients must connect with TLS 1.2 or later. |
| `tls_private_key_file` | string | (none) |  | PEM private key of the TLS certificate. Keep it readable only by rivetd. |
| `max_authentication_failures` | integer | `5` | 1 – 100 | Failed Authenticate requests after which a connection is closed. |
| `audit_log` | string | (none) |  | File that receives one line per authentication, permission denial and administrative request, with its outcome (src/server/audit.hpp); reopened on SIGHUP for rotation. Empty: no audit log. |

## [quotas]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `publish_bytes_per_second` | size | `0` | 0 – 16GiB | Publish bytes per second per principal, across its connections, for principals the policy file does not name; 0 is unlimited. A publish over the rate is delayed, or fails with throttled if the delay would exceed max_publish_delay. |
| `publish_burst_bytes` | size | `16MiB` | 64KiB – 16GiB | Bytes a principal may publish at once before the rate applies. |
| `max_publish_delay` | duration | `1s` | 0ms – 1m | Longest a publish is delayed to respect the rate before failing instead. |
| `fetch_bytes_per_second` | size | `0` | 0 – 16GiB | Fetch bytes per second per principal, across its connections, for principals the policy file does not name; 0 is unlimited. A fetch over the rate is never refused: it waits, at most max_fetch_delay, and returns less. |
| `fetch_burst_bytes` | size | `16MiB` | 64KiB – 16GiB | Bytes a principal may fetch at once before the rate applies. |
| `max_fetch_delay` | duration | `1s` | 0ms – 1m | Longest a fetch waits for its quotas. Keep it well below clients' request timeouts. |
| `policy_file` | string | (none) |  | Per-topic publish and fetch rates and per-principal overrides, one rule per line (docs/operations/runbooks.md, "Throttled clients"); reread on SIGHUP. Applies with or without require_authentication. |
| `max_connections_per_principal` | integer | `0` | 0 – 100000 | Connections one principal may hold at once; 0 is unlimited. In development mode every connection is 'anonymous', so this limits them all. |

## [log]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `level` | enum | `info` | debug/info/warn/error | Minimum level written to stderr. |

## [metrics]

| Option | Type | Default | Range | Description |
| --- | --- | --- | --- | --- |
| `enabled` | bool | `true` |  | Serve /metrics, /livez and /readyz over HTTP. |
| `listen_address` | string | `127.0.0.1` |  | Address for the operational HTTP endpoint. It has no authentication; keep it on loopback or a management network. |
| `port` | integer | `7481` | 0 – 65535 | Port for the operational HTTP endpoint; 0 picks a free port. |

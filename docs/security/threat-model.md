# Threat model

Status: describes release 0.1 as built. It lists what Rivet defends and what
it does not; each gap is stated so it can be weighed, not to be fixed by
wording.

## 1. Assets

| Asset | Why it matters |
| --- | --- |
| Record data | Applications' messages: confidentiality and integrity of topic contents. |
| Committed group positions | Wrong positions skip or replay data for a consumer group. |
| Topic metadata and the catalog | Names and configuration; deleting a topic destroys its data. |
| Availability | Producers and consumers depend on the server staying responsive. |
| Tokens | A token is the whole credential: whoever holds it acts as its principal. |
| TLS private key | Lets its holder impersonate the server. |

## 2. Actors and trust boundaries

| Boundary | Trusted side | Untrusted side |
| --- | --- | --- |
| Client listener (`server.listen_address`) | `rivetd` | Every network client until it authenticates; afterwards each principal only as far as the ACL grants. |
| Operational HTTP endpoint (`metrics.listen_address`) | `rivetd` | Anyone who can reach it. It has no authentication. |
| Local filesystem | `rivetd`'s user and the host's administrators | Other local users, kept out by file permissions only. |

People with shell access as `rivetd`'s user, or as root, are trusted
completely: they can read the data directory, the configuration, the
credentials file and the TLS key.

## 3. Supported deployment

The supported configuration is the only one Rivet claims to secure:

* TLS on the client listener (`security.tls_certificate_file` and
  `security.tls_private_key_file`). TLS 1.2 is the minimum and TLS 1.3 is
  preferred. Clients verify the chain against their CA file and check the
  host name or IP address.
* `security.require_authentication = true`, with token credentials
  (`security.credentials_file`) and an ACL file (`security.acl_file`) granting
  each principal only what it needs.
* The operational endpoint on loopback (the default) or on a management
  network.
* The data directory, credentials file, ACL file and TLS key owned by
  `rivetd`'s user and not readable by anyone else (the key at `0600`; rivetd
  warns at startup if it is readable by other users).

`rivetd` refuses to listen on a non-loopback address unless both TLS and
authentication are configured (`check_transport_policy`), so a server cannot
be exposed by accident.

## 4. Development mode

With `security.require_authentication = false`, the default, every client acts
as the principal `anonymous` with full access, including deleting topics. The
startup log says so at `warn` (`event=development_mode`), and the listener
defaults to loopback.

`server.allow_insecure_remote = true` permits a non-loopback listener
without TLS or without authentication. It exists for development on a trusted
network. It is never a supported production configuration, and the startup
log warns whenever it is in effect.

## 5. Credentials

* **Generation.** `rivetd --generate-credential NAME` draws 32 bytes from
  OpenSSL's CSPRNG (`RAND_bytes`) and prints them once, on stdout, as
  `rvt_` plus base64url. The `rvt_` prefix lets secret scanners and people
  recognise a token that has leaked. The command then prints the
  credentials-file entry.
* **Storage.** The server stores only each token's SHA-256 digest. A slow
  password hash would add nothing: with 256 bits of entropy a token cannot be
  recovered from its digest, and Rivet accepts no low-entropy secrets. A stolen
  credentials file therefore yields no usable token.
* **Verification.** The digest of the presented token is compared against
  every entry with `CRYPTO_memcmp`, and the scan never stops early. An unknown
  token and a revoked one get the same answer, `unauthenticated` "invalid
  credential". A token past its `expires_at` gets "credential expired"; that
  tells the token's holder nothing they could not infer.
* **Transmission.** The token travels in the Authenticate body. Without TLS it
  is visible on the network, which is one reason remote listeners need TLS.
* **Logging.** Tokens never appear in logs or error messages. A failed attempt
  is logged with the credential shown as `***`.
* **Lock-out.** After `security.max_authentication_failures` failures (default
  5) the connection is closed with Goodbye `unauthenticated`.
* **Rotation and revocation.** Edit the files and send `rivetd` SIGHUP. Both
  files are parsed before either is installed, and a file with any error
  leaves the files in force unchanged. A revoked token cannot open new
  sessions. Existing sessions keep their identity, but the ACL is consulted on
  every request, so removing a principal's grants takes effect at once.

## 6. Authorization

When authentication is on, everything not granted is denied. Grants are per
principal, on topics, groups and the cluster, by exact name, by prefix
(`orders-*`) or for all names (`*`). The file format is in
`src/security/acl.hpp`.

| Request | Needs |
| --- | --- |
| CreateTopic, DeleteTopic | `topic_create`, `topic_delete` on the topic |
| AlterTopicConfig, CreatePartitions | `topic_alter` on the topic |
| DescribeTopic, ListOffsets | `topic_describe` on the topic |
| ListTopics | `cluster = list_topics`; only topics the principal may describe are listed |
| Publish | `topic_publish` on the topic |
| Fetch | `topic_consume` on the topic |
| InitProducer | `topic_publish` on at least one topic |
| JoinGroup | `group_consume` on the group, and `topic_consume` on every subscribed topic |
| Heartbeat, LeaveGroup | `group_consume` on the group |
| CommitOffsets | `group_commit` on the group, and `topic_consume` on every topic committed |
| FetchCommittedOffsets | `group_describe` on the group, and `topic_describe` on every topic named; a request for every position omits topics the principal may not describe |
| DescribeGroup | `group_describe` on the group; positions of topics the principal may not describe are omitted |
| ServerStatus | `cluster = status` |

Every topic grant implies `topic_describe` on the same names, and
`group_consume` and `group_commit` imply `group_describe`.

**Audit trail.** With `security.audit_log` set, `rivetd` appends one logfmt
line per security-relevant event to that file (`src/server/audit.hpp`). The
file is made mode 0600 whenever it is opened, whoever created it, and is
reopened at its path on SIGHUP for rotation. Writes are synchronous, so use a
regular file on a local filesystem: a FIFO without a reader or a hung network
mount would stall the requests that record events.

| Event | Fields |
| --- | --- |
| `authenticated` | `principal`, `peer`, `mechanism` |
| `authentication_failed` | `peer`, `mechanism`, `reason`; the credential is never written |
| `authentication_lockout` | `peer`, `failures`, `action`: the connection closed at `max_authentication_failures` |
| `authentication_refused` | `principal`, `peer`, `reason`: a valid credential over `max_connections_per_principal` |
| `unauthenticated_request` | `peer`, `request`, `resource`: the first request of a connection that has not authenticated |
| `permission_denied` | `principal`, `peer`, `request`, `resource`, `operation` |
| `admin` | `principal`, `peer`, `request`, `resource`, `change`, `outcome` (`ok` or the error code), `detail` on failure |
| `security_reloaded`, `quota_policy_reloaded` | the counts loaded |
| `security_reload_failed`, `quota_policy_reload_failed`, `audit_reopen_failed` | `error` |
| `audit_started`, `audit_stopped` | `version` and `authentication`; `reason` |

* **`admin`** covers CreateTopic, DeleteTopic, AlterTopicConfig,
  CreatePartitions, and a CommitOffsets without a member, which is a manual
  reset of a group's positions.
  * `change` is what the request asks for: the partition count and the
    settings set, or the positions a reset sets, with at most eight spelled
    out.
  * A denied administrative request appears as `permission_denied`, not as
    `admin`.
* **`audit_stopped`** is the last line of an orderly shutdown. Without it,
  a file ends in a crash or was cut.
* **Not recorded:**
  * publishes, fetches and group membership traffic;
  * requests after the first on an unauthenticated connection, so that one
    connection cannot flood the file;
  * request bodies that do not decode, which are answered and the
    connection closed;
  * offline changes made by `rivet-admin` (`restore`, `repair`) while
    `rivetd` is stopped, which print their own reports.
* **Writing.** A line is written before the response it describes is sent.
  * A failed write is counted (`rivet_audit_write_failures_total`), is
    reported once in the operational log, and does not fail the request.
  * A write cut short by a full disk leaves a fragment. The next line
    starts on a new line, so the fragment never merges with an event.
* **Reading.** Parse the file as logfmt; don't grep it. Every value
  outside printable ASCII is escaped, so a line is always one line.
  However, a quoted value may hold client-supplied text such as
  `event=admin`, which a plain substring search would match. The event is
  the third field of each line.

**Existence.** The decision is made from the request alone, before the broker
is asked anything. A principal without permission gets `permission_denied`
whether or not the topic or group exists. Residual disclosure, accepted:

* a principal allowed to create a name learns that it exists, from
  `already_exists`;
* a principal allowed to describe names under a prefix learns which of them
  exist, from `unknown_topic`.

## 7. Transport

TLS is provided by OpenSSL 3 through `asio::ssl`. Both sides apply one
policy:

* TLS 1.2 minimum, TLS 1.3 preferred;
* OpenSSL security level 2 (at least 112-bit security, no SHA-1 signatures);
* no compression, no renegotiation;
* OpenSSL's default cipher suites, with server preference.

Plaintext sent to a TLS port fails the handshake and is closed without a
frame. When the server ends a TLS connection it sends no `close_notify`.
Rivet's framing makes truncation detectable on its own: frames are
length-delimited and an orderly close is announced with Goodbye.

## 8. Denial of service: the bounds that exist

| Bound | Where |
| --- | --- |
| 64 KiB payload limit until Hello completes; the advertised limit after it; a hard 64 MiB cap. Every size is checked from the header, before any allocation. | `wire-protocol.md` §5 |
| `server.max_connections`. On a plaintext listener an excess connection gets a Goodbye (at most 64 are being turned away at once); on a TLS listener it is simply closed. | `src/server/server.cpp` |
| `quotas.max_connections_per_principal` | `src/server/quotas.hpp` |
| `server.handshake_timeout` (includes the TLS handshake) and `server.idle_timeout` | `src/server/session.cpp` |
| Requests in flight and queued response bytes per connection. At either limit the server stops reading; the memory formula is in the header. | `src/server/server_config.hpp` |
| Publish bytes per second per principal and per topic: token buckets that delay a publish, then answer `throttled` | `src/server/quotas.hpp`, ADR 0008 |
| Fetch bytes per second per principal and per topic: a fetch over the rate waits and returns less, but is never refused | `src/server/quotas.hpp`, ADR 0008 |
| Appends and bytes pending per partition | `storage.max_pending_*_per_partition` |
| Longest fetch wait, list sizes and commit sizes | `docs/reference/configuration.md`, `wire-protocol.md` §12 |

## 9. Gaps and what is out of scope

* **No encryption at rest.** The data directory and the metadata log are
  plaintext on disk. Use filesystem permissions and disk encryption.
* **The operational HTTP endpoint is unauthenticated.** `/metrics` exposes
  counters and topic-level series. Keep it on loopback (the default) or on a
  management network.
* **Authentication throttling is per connection only.** Each connection gets
  `max_authentication_failures` attempts and there is no per-address
  throttling. Guessing a 256-bit token online is infeasible; flooding
  attempts costs only connections, which are bounded.
* **Unauthenticated connections hold slots.** A client that completes Hello
  but never authenticates keeps its connection until `idle_timeout` (default
  10 minutes). Such connections count only against `max_connections`, so
  enough of them can exhaust it.
* **Request rate is not quota-limited.** Publish and fetch bytes are
  limited per principal and per topic (ADR 0008). Requests that carry few
  bytes (metadata, heartbeats, commits) are bounded only by the
  per-connection in-flight limit and the connection caps.
* **Revocation does not end live sessions.** A session keeps a revoked
  identity until it closes (its grants can still be withdrawn). Ending such
  sessions at once requires a restart.
* **No mutual TLS.** There are no client certificates.
* **Certificate rotation needs a restart.** The TLS certificate and key are
  read only at startup.
* **The audit log is not tamper-evident, and not complete.**
  `security.audit_log` records:
  * authentication;
  * refusals: permission denials, lock-outs, connection-limit refusals,
    and the first unauthenticated request of each connection;
  * every administrative request, with what it asked for and its outcome
    (section 6, "Audit trail", which also lists what is not recorded).

  Anyone who can write the file, the host's root or `rivetd`'s user, can
  also alter it. Lines are not synced, so an operating-system crash can
  lose the last ones. Ship the file off the host if it must survive either.
* **Out of scope.** Compromise of the host or of `rivetd`'s user, side
  channels on the host, and the integrity of the distribution's OpenSSL
  packages.

## 10. Where it is implemented

| Path | Contents |
| --- | --- |
| `src/security/token.*` | Token generation, SHA-256, constant-time comparison |
| `src/security/credentials.*` | The credentials file |
| `src/security/acl.*` | The ACL file and its decisions |
| `src/security/tls.*` | Server and client TLS contexts and host verification |
| `src/server/access_control.*` | The Authenticator and Authorizer seams and their implementations |
| `src/server/dispatcher.cpp` | Which permissions each request needs |
| `src/server/quota_policy.*` | The quota policy file |
| `src/server/quotas.*` | Publish and fetch quotas per principal and per topic, and the connection cap |
| `src/server/audit.*` | The audit log |
| `src/daemon/daemon.cpp` | Loading, SIGHUP reload, transport policy |

# ADR 0008: Per-topic and per-principal quotas from an operator policy file

Status: accepted (2026-11-16)

## Context

Rivet is one node with one disk. Everything that publishes shares that
disk's write bandwidth and `fsync` capacity, and everything that fetches
shares the network and the page cache. Before this decision the only rate
limit was a publish byte rate per principal (`quotas.publish_bytes_per_second`).
Two gaps were recorded in the threat model:

* **A topic could not be limited.** Telemetry ingestion from many
  principals can saturate the disk and starve every other topic, however
  each principal is limited. The brief lists per-topic quotas among the
  adjacent extensions.
* **Fetches were not limited at all.** One consumer reading a large
  backlog could take all of the server's bandwidth.

The quota was also charged in the session before the request was
authorized. With one bucket per principal that only wasted the offender's
own quota. With a bucket shared by everyone publishing to a topic, it
would let a principal with no publish permission throttle every principal
that has one.

## Decision

1. **Limits live in an operator-owned policy file** (`quotas.policy_file`),
   one rule per line: scope (`topic` or `principal`), pattern, direction
   (`publish` or `fetch`), rate, and optional burst. `rivetd` reads it at
   startup, where an unusable file stops startup, and rereads it on
   SIGHUP, where an unusable file keeps the policy in force. The format and
   its rules are in `src/server/quota_policy.hpp`.
2. **A rule limits each matching name separately.** `topic telemetry-*
   publish 50MiB` gives every telemetry topic its own 50 MiB/s, not 50 MiB/s
   among them all. Where several rules match, the most specific decides:
   an exact name, then the longest prefix, then `*`. A principal without a
   rule falls back to the server-wide default for the direction. A topic
   without a rule is not limited.
3. **Admission happens after authorization.** The dispatcher asks for
   quota only once the request's permissions are checked, so a request
   spends only quota its principal may use. A request still waiting for
   quota when its connection closes is not run.
4. **A publish must fit both buckets**, its principal's and its topic's.
   The longer of the two waits is the delay. Beyond `max_publish_delay` the
   publish fails at once with `throttled`, naming the quota that refused
   it, and is charged to neither bucket.
5. **A fetch is never refused.** A refused fetch is retried at once, so
   refusing costs more than it saves. Instead, while a bucket is in debt,
   the fetch waits, at most `max_fetch_delay`. Its byte budget is then cut
   to what the buckets hold, and the bytes it sends are charged
   afterwards. Because a fetch always returns its first batch (delivery
   contract §11), consumers always progress. Over time a consumer receives
   its rate plus at most one batch per fetch.

## Alternatives considered

* **Quotas as topic configuration**, set with CreateTopic and
  AlterTopicConfig. This would show the limit next to the topic's other
  settings. But anyone holding `topic_alter` could lift their own limit,
  which defeats its purpose. It would also need new fields in the metadata
  log entries, the snapshot and three wire messages: a format change, and
  under `compatibility.md` rule 2 a one-way upgrade for every data
  directory, for a setting that is policy, not data.
* **One bucket shared by every topic matching a pattern.** That would be
  an aggregate limit, which is useful for a tenant's whole namespace. It is
  harder to explain, because a busy topic then slows its siblings, and it
  is not what "per-topic" means. It can be added later as a separate rule
  kind without changing these semantics.
* **Refusing over-quota fetches with `throttled`.** That is simpler, but
  it turns backpressure into retry traffic, and the SDK's consumer would
  have to back off on its own, differently for every client.
* **Delaying fetches without cutting their budget.** A delay capped at
  `max_fetch_delay` does not limit a client that asks for large responses:
  it would receive `max_bytes` per delay, whatever its rate.

## Consequences

* An operator can protect the disk and the network per topic and per
  principal without a restart, and the limits cannot be changed through the
  API.
* The limits are not visible through `rivetctl`. The file is the record,
  and `/metrics` shows what the quotas do: `rivet_quota_delayed_total`,
  `rivet_quota_delay_seconds_total`, `rivet_quota_throttled_total{quota}`,
  `rivet_quota_fetch_budget_cut_total`, `rivet_quota_policy_rules` and
  `rivet_quota_buckets`.
* Request rate is still not limited. Requests that carry few bytes
  (metadata, heartbeats, commits) are bounded only by the per-connection
  in-flight limit and the connection caps.
* A denied publish no longer charges its principal's own bucket either.
* Bucket state is in memory. A restart starts every bucket full, which can
  let through one burst per bucket.

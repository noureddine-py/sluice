# ADR 0004: Server-side assignment with eager generations

Status: accepted (2026-11-15)

## Context

Consumer groups need partition assignment and fencing of stale members.
Kafka's design (client-side assignment through a two-phase join/sync
exchange) supports pluggable strategies at the cost of protocol complexity.

## Decision

The coordinator computes a deterministic round-robin assignment itself and
returns it from JoinGroup. A new generation starts only when membership or a
subscription changes; other members learn of it through `rebalance_required`
on their next heartbeat or commit and rejoin, which returns the current
assignment without starting another generation. Generations embed the
server incarnation so they stay monotonic across restarts without being
journaled.

## Consequences

* One round trip to join; no leader election among clients; the assignment
  is testable as a pure function.
* Reassignment is eager: until a member notices the new generation it may
  still process partitions it no longer owns. Its commits are fenced, so
  broker state stays correct, and the duplicates are within the documented
  at-least-once contract. Cooperative (incremental) rebalancing is not
  provided.
* Only one assignment strategy exists. Adding another means a protocol
  field, not a client plug-in.

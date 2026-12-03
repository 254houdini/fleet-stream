# Architecture Decision Records

Each ADR records one significant decision: the context, the options considered, what was chosen and what it costs.
ADRs are numbered and never rewritten. If a decision changes, add a new ADR that supersedes the old one and
update the old one's status.

| ADR | Title | Status |
|---|---|---|
| [0001](0001-why-redpanda.md) | Use Redpanda as the event log | Accepted |
| [0002](0002-ping-schema-and-event-id.md) | Ping schema v1: client-generated UUIDv7 event IDs, JSON encoding | Accepted |
| [0003](0003-batch-ingest-api.md) | Batch ingest API: all-or-nothing batches, retried whole | Accepted |
| [0004](0004-geofence-state-in-the-batch-transaction.md) | Geofence state in Postgres, one transaction per batch, outbox for publishing | Accepted |
| [0005](0005-trips.md) | Trips: a per-vehicle state machine, closed by stops or by a sweeper | Accepted |
| [0006](0006-map-fan-out.md) | Map feed: Redis Pub/Sub fan-out, 250 ms coalescing, drop slow clients | Accepted |

New ADRs start from [`template.md`](template.md).

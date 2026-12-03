# ADR-0004: Geofence state in Postgres, one transaction per batch, outbox for publishing

- **Status:** Accepted (2026-11-30, after the load test and failure drills)
- **Date:** 2026-11-29

## Context

A geofence alert is a *transition*: "vehicle X entered fence A" is only true if X was outside A before.
So alerts need state ("X is inside {A, C}"), and that state has to survive consumer crashes, replays and
rebalances. The README asks for exactly one alert per transition, published with p95 latency under 5 s.

The consumer processes a batch at-least-once: after a crash, every record since the last committed offset
is delivered again.

## Options considered

- **State in memory.** Lost on every restart and rebalance: every vehicle "enters" every fence again after
  each crash. Rejected.
- **State in Redis, alerts in Postgres.** Two systems, two writes. A crash between them breaks it: if Redis
  is written first, the replay sees "already inside", detects no transition, and the alert is **lost**. If
  Postgres is written first, the replay re-evaluates against stale Redis state and writes a duplicate.
  Rejected.
- **State, pings and alerts in one Postgres transaction.** Either all of it commits or none of it does. On
  replay the pings already exist, the insert returns no new rows, and no transition is evaluated again.
  After a crash before the commit, nothing was saved, and the replay does everything properly. Chosen.

Publishing to Redis can't be part of the Postgres transaction, so publishing needs its own guarantee.

## Decision

- **One transaction per polled batch:**
  1. `INSERT … SELECT FROM unnest(…) ON CONFLICT DO NOTHING RETURNING event_id`: only the **new** pings
     drive the state machine.
  2. `SELECT … FROM vehicle_state WHERE vehicle_id = ANY(…) ORDER BY vehicle_id FOR UPDATE`.
  3. Per vehicle, apply the new pings in `recorded_at` order (`internal/vstate`). A ping not newer than
     `last_recorded_at` is skipped: a late ping never moves state backwards.
  4. Write alerts (`ON CONFLICT DO NOTHING`), trips (ADR-0005) and one upserted `vehicle_state` row per
     vehicle, in one pipelined `pgx.Batch`.
  5. Commit.
- **Alert IDs are deterministic:** UUIDv5 of `event_id|geofence_id|kind` in a fixed namespace, and
  `UNIQUE (event_id, geofence_id, kind)` backs it up. The same alert always gets the same ID.
- **Transactional outbox:** alerts are written with `published_at = NULL`. After the commit, the consumer
  selects unpublished alerts `FOR UPDATE SKIP LOCKED`, publishes them to the Redis channel `alerts`, and
  sets `published_at`. It also runs once at startup, to pick up alerts a crash left unpublished. A crash
  between publishing and the update republishes them (at-least-once), and the browser dedupes by `alert_id`.
- **Offsets are committed last,** after the transaction, the Redis position update and the outbox pass.
- **Geometry:** simple polygons only, one outer ring. Holes and MultiPolygons are rejected when the file is
  loaded. Lon/lat are treated as flat x/y, which is accurate enough at city scale. A point exactly on an edge
  or vertex counts as **outside**.
- **First sight of a vehicle:** with no stored state, the fences it's inside produce `enter` alerts.

## Consequences

- Correctness under replay comes from the database, not from careful code paths: a replay is a no-op by
  construction.
- `alert_latency_seconds` is measured at publish time (recorded_at → published), not at store time.
- The batch transaction now holds row locks on the batch's vehicles. Each vehicle is on one partition, and
  one partition has one consumer, so batches from different consumers don't contend. During a rebalance
  they can; locks are always taken in `vehicle_id` order, so they wait rather than deadlock.
- Two consumers could publish the same alert only if one crashed after publishing; `SKIP LOCKED` stops
  concurrent passes publishing it twice.
- Postgres now does more work per batch than "insert pings". The load test measures whether that is the bottleneck.

## Validation

- `internal/vstate`: transition tests (outside→inside, inside→inside, two fences at once, late pings,
  replays), and `internal/geofence`: square, concave C, vertex, edge, far point.
- `internal/consumer/integration_test.go`: processing the same batch twice leaves the alert count unchanged and
  publishes nothing new.
- Crash tests and drills: after hard kills, no `(vehicle, fence)` pair has two `enter`s (or two `exit`s) in a
  row, and every alert has `published_at` set. Results: [docs/results.md](../results.md).
- **Result:** 0 repeated transitions and 0 unpublished alerts in every crash run and drill. Alert latency p95 was 0.24 s at 500 pings/s and 0.97 s at 10k/s with three consumers (target 5 s). The transaction is also the single-consumer bottleneck at 10k/s (db stage p50 0.33 s per batch), which three consumers resolve. [Load test](../results.md#load-test-ramp-to-10000-pingss).

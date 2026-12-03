# ADR-0006: Map feed: Redis Pub/Sub fan-out, 250 ms coalescing, drop slow clients

- **Status:** Accepted (2026-11-30, after the load test and failure drills)
- **Date:** 2026-11-29

## Context

Browsers need every vehicle's current position on connect, then a steady stream of updates and alerts.
With 1,000 vehicles at 10 Hz that is 10,000 updates a second, more than a browser on a slow network can
take, and the target is ping-to-screen p95 under 2 s.

## Options considered

- **mapapi consumes Redpanda directly.** In the consumer group, each instance only gets some partitions, so
  every mapapi instance would need its own group reading all 12 partitions, plus its own copy of the
  "newest position" logic that the consumer already has. More load on the broker, and more moving parts.
- **Redis Pub/Sub, fed by the consumer.** The consumer already writes the newest position per vehicle
  (atomically, newer-only) and can publish each change. Pub/Sub keeps nothing, so a subscriber that's down
  misses messages, but the map takes a snapshot on every connect anyway.

**Per browser:** one Redis subscription per browser, or one per process with an in-process hub.

**Slow clients:** block the hub until a slow client catches up, drop its messages, or drop the client.

## Decision

- **Redis Pub/Sub.** The consumer publishes on `positions` (from the newer-only Lua script) and `alerts`
  (from the outbox, ADR-0004).
- **One subscription per mapapi process** and a hub goroutine that copies each message to every client.
- **Snapshot plus stream, subscribe first.** A connection registers with the hub *before* reading the
  snapshot (`HGETALL vehicles:pos`), so nothing published in between is lost. The browser drops any
  update older than what a marker already shows.
- **Coalescing:** positions are collected for **250 ms** (`MAPAPI_FRAME_INTERVAL`), keeping the newest per
  vehicle, and sent as one frame. 1,000 vehicles at 10 Hz becomes at most 4 frames a second. Alerts are never
  coalesced (every one is shown), but the ones that arrive in an interval go out together in one `alerts`
  frame, so a client gets at most two frames per interval.
- **Slow clients are dropped.** Each client has a buffer of **32 frames** (at least 4 s of frames). The hub never
  blocks: a send to a full buffer drops that client, which reconnects (with backoff) and resyncs from a
  fresh snapshot.
- **Message format:** `{"type":"snapshot"|"positions","sent_at",…,"vehicles":[{id,lat,lon,speed_kph,heading,recorded_at}]}`
  and `{"type":"alerts","sent_at",…,"alerts":[{alert_id,vehicle_id,geofence_id,geofence_name,kind,lat,lon,recorded_at,published_at}]}`.
- **Origin check:** `coder/websocket` accepts only the page's own origin (plus `MAPAPI_ALLOWED_ORIGINS`).

## Consequences

- One slow browser can't freeze the others, and it gets a correct picture again on reconnect.
- The coalescing interval adds up to 250 ms to freshness; it's the largest fixed part of the budget. It
  adds the same to an alert's arrival on the map, against a 5 s target.
- Pub/Sub while mapapi is disconnected from Redis loses updates until the next ones arrive (about one ping
  interval). Alerts lost that way are still in Postgres, and the page loads recent ones from `/api/alerts`.
- Several mapapi instances behind a load balancer would each hold their own subscription, which Redis
  handles well.

## Validation

- `internal/mapapi/hub_test.go`: a client that never reads is dropped while the others receive every frame;
  coalescing keeps only the newest position per vehicle; a burst of 100 alerts reaches a client with a
  4-frame queue whole and in order; another origin gets 403.
- `internal/mapapi/integration_test.go`: the first frame is the snapshot, then position frames follow; opening and
  closing 100 connections leaves the goroutine count at its baseline.
- `map_freshness_seconds` p95 against the 2 s target. Results: [docs/results.md](../results.md).
- **Result:** freshness p95 0.48 s at 500 pings/s and 0.99 s at 10k/s with three consumers (target 2 s), with 0 slow clients dropped. The drills found one bug, a burst of alerts dropping a healthy client (see Updates), now fixed. [Latency](../results.md#latency-at-a-steady-500-pingss), [drills](../results.md#failure-drills).

## Updates

- **Failure drills: alerts are batched per frame.** The first design sent each alert as its own
  frame, at once. In the poison-record drill, 60 alerts were published in one second when the simulator
  restarted, and mapapi dropped the only browser, which was reading normally, as a slow client: 60 frames
  can't fit in a 32-frame queue. The outbox can publish up to 500 alerts at once after an outage, so this
  would happen in production too. Alerts now go out in one `alerts` frame per interval, which costs at most
  250 ms on the map. The 5 s alert target is measured at the Redis publish, so it doesn't change.

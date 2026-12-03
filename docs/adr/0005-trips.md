# ADR-0005: Trips: a per-vehicle state machine, closed by stops or by a sweeper

- **Status:** Accepted (2026-11-30, after the load test and failure drills)
- **Date:** 2026-11-29

## Context

A trip is one continuous journey: where and when it started and ended, how far it went. Trips must be
correct under the same crash, replay and rebalance conditions as geofence alerts (ADR-0004), and a vehicle
that simply stops sending must not leave a trip open forever.

## Options considered

**Trip ID:** a random ID per trip would give a replay a second copy of the trip. Using the `event_id` of the
ping that started the trip makes the ID a function of the data, so a replay produces the same trip.

**Where the sweeper (closing trips of silent vehicles) runs:**

- *A TimescaleDB job.* One place, but the trip rules would exist twice, in Go and in SQL.
- *A goroutine in every consumer.* One copy of the rules, but with 3 consumers, three sweepers race.
- *A goroutine in every consumer, guarded by a Postgres advisory lock.* One copy of the rules, and only one
  sweep runs at a time.

## Decision

- **Rules** (configurable: `TRIP_MOVING_KPH`, `TRIP_STOP_AFTER`, `TRIP_MIN_DISTANCE_M`):
  - *moving* = speed above **5 km/h** (the reported speed, or speed derived from the previous position if a
    ping has none);
  - a trip **starts** at the first moving ping when no trip is open;
  - it **ends** at the last moving ping before a stop, or a silence, of **3 minutes** or more. A shorter stop,
    such as a traffic light or a short delivery, doesn't end it;
  - trips with fewer than **2** moving pings or under **100 m** are discarded.
- **State** lives in `vehicle_state` (`trip_*` columns, `stopped_since`, `last_lat`/`last_lon`) and is updated
  in the same transaction and loop as geofences, with the same rule: pings in `recorded_at` order, late
  pings skipped.
- **`trips` table:** a trip is written once it qualifies, upserted at most once per batch while open, and closed
  by setting `ended_at`. A partial unique index allows at most one open trip per vehicle, so the database
  itself rejects an "open twice" bug.
- **Distance:** haversine between consecutive applied pings, summed over the trip's moving pings.
- **Sweeper:** every consumer runs it once a minute. It takes `pg_try_advisory_xact_lock`, so only one
  runs at a time. It locks the `vehicle_state` rows of open trips with no ping for **10 minutes**
  (`TRIP_IDLE_TIMEOUT`), in `vehicle_id` order with `SKIP LOCKED`, closes the trips at their last moving
  ping, and commits. It takes the same row locks as the batch transaction, so the two can't race on a
  vehicle.

## Consequences

- Replays produce the same trips. A ping skipped as late doesn't zig-zag the path or inflate the distance.
- The sweeper compares the device clock (`last_recorded_at`) with the server clock. If the consumer is
  more than 10 minutes behind (a long outage, then catching up), the sweeper can close a trip early, and the
  backlog then starts a second one, so the trip is split in two. The 10-minute timeout is deliberately much
  longer than the 3-minute stop rule to make that rare. The fix would be to pause the sweeper while
  consumer lag is high.
- A vehicle that stops sending has its trip closed after 10 minutes, at its last moving ping, so the
  recorded end time is still accurate.

## Validation

- `internal/vstate` tests: move → stop 1 min → move is one trip; move → stop 4 min → move is two; GPS
  jitter at 3 km/h while parked is not a trip; trips under 100 m are discarded; silence ends a trip; one
  upsert per batch.
- `internal/consumer/integration_test.go`: the sweeper closes an idle trip.
- After the crash tests and drills, no vehicle has overlapping trips, and the gaps-and-islands SQL
  cross-check on raw pings matches `trips` for a sample of vehicles. Results: [docs/results.md](../results.md).
- **Result:** the cross-check matched every sampled trip (25/25 after crash run D, 29/29 after the 20-minute run, 25/25 after 10k/s) with 0.000% distance difference, and 0 overlapping trips. At 10k/s, trips had 1-8 fewer moving pings than the raw data because of late pings, now counted by `consumer_late_pings_total`. After a restart, the sweeper closed 997 idle trips within a minute. [Trips cross-check](../results.md#trips-cross-check).

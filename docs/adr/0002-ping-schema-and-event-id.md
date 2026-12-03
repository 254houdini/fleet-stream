# ADR-0002: Ping schema v1: client-generated UUIDv7 event IDs, JSON encoding

- **Status:** Accepted (2026-11-30, after the load test and failure drills)
- **Date:** 2026-11-29

## Context

`internal/ping` defines the GPS ping that the simulator sends, the ingest API produces to `gps.pings`, and the
consumer stores. Delivery is at-least-once (ADR-0001), so duplicates are expected, and "zero lost events, no
duplicates" depends on one field: `event_id`, the key that idempotent writes deduplicate on.

The duplicate that matters most:

1. The simulator sends a ping.
2. The ingest API writes it to Redpanda, which acknowledges it.
3. The HTTP response is lost on the way back, so the simulator retries the same ping.

The broker's idempotent producer doesn't help here: it only removes duplicates from the producer's own internal
retries. The HTTP retry is a new request, and Redpanda stores it a second time.

## Options considered

**Who creates `event_id`:**

- **The ingest API, per request.** The retry in step 3 is a new request and gets a new ID, so the two copies look
  like different events and both get stored. Deduplication can't work.
- **The ingest API, derived from content** (a hash of `vehicle_id` and `recorded_at`). Retries hash the same way,
  but two genuinely different readings with the same timestamp collide, and the rule becomes a hidden
  contract every producer has to reproduce exactly.
- **The device (simulator), once, when it records the reading.** It keeps the ID with the ping until it gets a
  success response, and sends the same ID on every retry. The retry carries the original ID, and the duplicate is
  absorbed downstream.

**Which ID format:**

- **UUIDv4 (random).** No ordering. New keys land at random places in a B-tree index, so as the table grows
  inserts touch pages all over the index instead of the newest few.
- **UUIDv7 (RFC 9562).** A 48-bit millisecond timestamp followed by random bits. IDs created close together sort
  together, so index inserts land on the right-hand edge, the way a timestamp or serial key does. It is still
  random enough to generate without coordination.
- **ULID / Snowflake.** Similar ordering, but not a UUID, so they would need their own column type and validation
  in Go, Python and Postgres.

**Encoding:** JSON or Protobuf (discussed under Consequences).

## Decision

- **The device creates `event_id`** when it records the ping, and reuses it on every retry. The ingest API
  validates it and never creates or replaces it.
- **`event_id` is a UUIDv7 in canonical form** (36 characters, hyphenated). Validation rejects other versions and
  other string forms.
- **Go dependency:** `github.com/google/uuid` v1.6.0. The Go 1.25 standard library has no UUID package. This one is
  BSD-3 licensed, has no dependencies of its own, and supports parsing and v7.
- **Schema v1 fields:** `v`, `event_id`, `vehicle_id`, `recorded_at` (RFC 3339 with an offset; stored as UTC,
  microsecond precision), `lat`, `lon` (float64), and the optional `speed_kph` and `heading`. The golden example
  is `internal/ping/testdata/ping_v1.json`, and the Go and Python tests both decode it.
- **Strict decoding at the edge:** unknown fields, missing required fields and timestamps without an offset are
  rejected, so a producer bug (`vehicleId`, a naive local timestamp) fails at the ingest API instead of
  corrupting data quietly.
- **Encoding: JSON.**

## Consequences

- **Retries are safe** for every producer that follows the rule. A producer that creates a new ID per attempt
  breaks deduplication, and nothing downstream can detect it. The simulator's tests must cover retries.
- **TimescaleDB:** a unique index on a hypertable must include the time partitioning column, so the dedupe
  constraint will be `UNIQUE (event_id, recorded_at)`, not `event_id` alone. That works because a retry carries
  the same `recorded_at` as well as the same ID. A producer that reused an ID with a different timestamp would not be
  caught; the device-side rule above makes that a bug, not a case to handle.
- **The ID carries a timestamp.** It shows roughly when the ping was created, which is fine here: `recorded_at` is
  in the message anyway.
- **Python:** `uuid.uuid7()` exists from Python 3.14. The simulator either requires 3.14 or implements v7
  itself.
- **Changing the schema:** anything a v1 reader would misinterpret means a new `v`, and readers keep decoding
  older versions until those messages have aged out of the topic. Because v1 decoding is strict, even adding an
  optional field needs a new version or a coordinated reader rollout.
- **JSON costs:** larger messages and more CPU than a binary format, and no schema enforced by the broker.
  At 10,000 events/sec of ~250-byte messages that is ~2.5 MB/s, which is small for this setup.

**What would make us switch to Protobuf** (a new ADR that supersedes the encoding part of this one):

- profiling at the target rate shows JSON encoding/decoding as a significant share of ingest or consumer CPU, or
  message size becomes the limit on broker disk or network;
- the target rate goes up by an order of magnitude;
- consumers we don't control appear (other teams or languages) and need generated types or
  schema-registry checks;
- schema changes become frequent enough that hand-maintained Go and Python structs drift.

## Validation

- `go test ./internal/ping` passes, including the golden-file test. Renaming a JSON field makes it fail (checked).
- The simulator's tests decode `testdata/ping_v1.json` and produce pings that `ping.Decode` accepts.
- After the consumer crash test, every `event_id` sent appears in TimescaleDB exactly once, including
  pings the simulator retried.
- **Result:** 4 crash runs of 500,000 pings: 0 missing, 0 duplicate rows, with up to 7,400 replays absorbed by `ON CONFLICT DO NOTHING`. In the 20-minute run, the simulator's 8 retried batches added 250 records to the topic and no rows. [Crash tests](../results.md#zero-loss-under-consumer-crashes), [20-minute run](../results.md#latency-at-a-steady-500-pingss).

## Updates

- **2026-11-29, strict keys:** `ping.Decode` also rejects field names in the wrong case (`VEHICLE_ID`) and duplicate
  keys (`{"lat":1,"lat":2}`). `encoding/json` alone accepts both, so a body could mean different pings to
  different parsers.
- **2026-11-29, simulator:** the simulator requires Python 3.14 and uses `uuid.uuid7()`.
- **2026-11-29, consumer validation:** the consumer validates each record against the record's own timestamp (when the broker
  accepted it), not its own clock, so a replay gives the same answer as the first pass. Records that fail go
  to `gps.pings.dlq`.

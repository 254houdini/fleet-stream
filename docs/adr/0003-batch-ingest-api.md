# ADR-0003: Batch ingest API: all-or-nothing batches, retried whole

- **Status:** Accepted (2026-11-30, after the load test and failure drills)
- **Date:** 2026-11-29

## Context

At 10,000 pings/sec, one HTTP request per ping is 10,000 requests a second: hard for one Python simulator
process and wasteful for the server. Real trackers buffer and upload in batches too. The API's status codes
are also the simulator's retry contract, and "zero lost events" depends on the simulator retrying exactly
the right failures with exactly the same pings (ADR-0002).

## Options considered

**Body shape:** a JSON array of pings, newline-delimited JSON, or one ping per request. An array is one
`json.Decoder` call in Go and one `json.dumps` in Python, and it's easy to read in a debugger.

**Validation of a batch with some invalid pings:**

- *Partial acceptance* (store the valid ones, report the invalid ones). The client then has to rebuild a
  smaller batch from the response before retrying, and a bug there resends or drops pings. Every response
  needs per-ping status.
- *All or nothing.* One invalid ping rejects the whole batch with 400, and nothing is produced. A batch is
  either entirely accepted or entirely not, so the client's bookkeeping stays one bit per batch.

**Partial produce failure:** if the broker accepts some records of a batch and then times out, the API
can't take them back.

## Decision

- `POST /pings`, `Content-Type: application/json`, body a JSON array of 1 to **500** pings, at most
  **1 MiB**.
- **All or nothing.** Every ping is decoded and validated (`ping.Decode`, `ValidateAt`) before anything is
  produced. Any invalid ping → 400 with `{"error": ..., "pings": [{"index": i, "errors": [{field, message}]}]}`.
- The API re-encodes each decoded ping, so the topic only holds the canonical form, keyed by `vehicle_id`.
- It answers **only after `ProduceSync` returns** with every record acknowledged (`acks=all`, idempotent
  producer). Otherwise 503 with `Retry-After: 1`.

| Code | Meaning | Client does |
|---|---|---|
| 200 | every ping is in Redpanda: `{"accepted": n}` | records the IDs as acknowledged |
| 400 | the batch is invalid (or empty, or > 500) | logs the body, doesn't retry |
| 413 | body over 1 MiB | logs, doesn't retry |
| 415 | not `application/json` | logs, doesn't retry |
| 429, 5xx, connection error, timeout | not stored, or not known to be stored | retries the identical body, with exponential backoff and jitter, at least `Retry-After` |

- **A partial produce failure is a 503**, and the client retries the whole batch. The records that were
  already written are written a second time. That is accepted: the consumer's insert is idempotent on
  `(event_id, recorded_at)`, so the copies are absorbed. This is at-least-once working as designed.

## Consequences

- The client's rule is simple: one outcome per batch, and a retry resends the same bytes.
- One bad ping holds back 499 good ones until the client fixes it. For a simulator that's a bug to fix,
  not a case to tolerate; for real devices, a per-ping quarantine might be worth revisiting.
- Retries after a partial failure put duplicates on the topic. The crash-test results show how many were
  absorbed.
- 500 pings fit in about 125 KB, so 1 MiB leaves plenty of room for longer vehicle IDs.

## Validation

- `internal/ingest/handler_test.go`: 200 with keys and values checked, 400 with the bad ping's index, 400 for an
  empty or oversized batch, 413, 415, 503 with `Retry-After`, and one bad ping out of 500 producing nothing.
- `simulator/tests/test_sender.py`: retries send byte-identical bodies; 400, 413 and 415 are not retried.
- Redpanda-restart drill: the API returns 503 while the broker is down and the simulator
  recovers on its own. Results: [docs/results.md](../results.md).
- **Result:** the Redpanda-restart drill returned 503 four times, and the simulator retried those batches; the ingest-kill drill caused 12 retries. Both had 0 missing. At 10k/s for 10 minutes: 0 rejected, ingest p95 0.098 s. [Drills](../results.md#failure-drills), [load test](../results.md#load-test-ramp-to-10000-pingss).

# fleet-stream

Real-time fleet tracking: 1,000 simulated vehicles around Nairobi, streamed through Redpanda into
TimescaleDB and Redis, with geofence alerts and a live map.

## Architecture

```
simulator (Python, 1,000 vehicles)
   │  HTTP POST /pings
   ▼
ingest API (Go) ──► Redpanda topic gps.pings (key = vehicle_id, 12 partitions)
                          │
                          ▼
                    consumer (Go): dedupe on event_id, geofence checks
                       │                          │
                       ▼                          ▼
              TimescaleDB (history, trips)   Redis (last position)
                                                  │
                                                  ▼
                                    WebSocket API ──► live map

Prometheus + Grafana: events/sec, consumer lag, p95 alert latency
```

## Targets

These are the acceptance criteria the system is measured against.

| Metric | Target |
|---|---|
| Throughput | 10,000 events/sec sustained |
| Map freshness (ping created → visible on map) | p95 < 2 s |
| Geofence alert latency (ping created → alert emitted) | p95 < 5 s |
| Data loss | Zero lost events, including when the consumer crashes |

Delivery semantics: at-least-once from producer to storage, made effectively-once by idempotent writes
keyed on `event_id`.

Constraints: $0 budget, runs locally with Docker Compose.

## Repository layout

| Path | Contents |
|---|---|
| `simulator/` | Python vehicle simulator |
| `ingest/` | Go HTTP ingest service (producer) |
| `consumer/` | Go stream consumer (dedupe, geofences, storage) |
| `internal/` | Go packages shared by ingest and consumer (event schema) |
| `deploy/` | Config mounted into containers (SQL init, Prometheus, Grafana) |
| `docs/adr/` | Architecture decision records |

## Decisions

See [`docs/adr/`](docs/adr/).

## Status

Week 1: repository setup and infrastructure. No services implemented yet.

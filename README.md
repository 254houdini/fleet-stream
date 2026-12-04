# fleet-stream

Real-time fleet tracking: 1,000 simulated vehicles around Nairobi, streamed through Redpanda into
TimescaleDB and Redis, with geofence alerts, trips and a live map. Runs on one laptop with Docker Compose,
and every claim below has a measurement and a script that repeats it.

![The live map: 1,000 vehicles, five geofences and the alert feed (time-lapse, one frame every 5 s)](docs/img/live-map.gif)

## Architecture

```text
simulator (Python 3.14, 1,000 vehicles)
   │  POST /pings: JSON array of up to 500 pings, retried with the same event_ids
   ▼
ingest (Go) ── validates (internal/ping) ──► Redpanda gps.pings (12 partitions, key = vehicle_id, acks=all, fsync on)
                                                    │                       └─► gps.pings.dlq (records that can never be decoded)
                                                    ▼
consumer (Go, consumer group, 1-12 instances)
   one Postgres transaction per batch: pings (ON CONFLICT DO NOTHING) + vehicle state + geofence alerts + trips
   then: Redis positions (Lua, newer-only) + publish unpublished alerts (transactional outbox)
   then: commit offsets
        │                                   │
        ▼                                   ▼
 TimescaleDB (history, alerts, trips)   Redis (vehicles:pos hash; pub/sub "positions", "alerts")
                                            │
                                            ▼
                               mapapi (Go): snapshot + 250 ms frames over WebSocket
                                            │
                                            ▼
                               browser: Leaflet + OpenStreetMap, measures its own freshness

Prometheus scrapes Redpanda, ingest, consumer and mapapi ──► Grafana dashboard (provisioned from git)
```

Delivery is at-least-once from the simulator to storage, made effectively-once by idempotent writes keyed
on `event_id`, which the device creates once and reuses on every retry ([ADR-0002](docs/adr/0002-ping-schema-and-event-id.md)).
A state change and its consequences (alerts, trips) commit in the same transaction as the pings that
caused them, so a replay after a crash changes nothing ([ADR-0004](docs/adr/0004-geofence-state-in-the-batch-transaction.md)).

## Results

Measured on 2026-11-29 and 2026-11-30 on the development machine (4 CPUs, 7.9 GB of RAM, Docker Desktop
with 3.76 GiB, and the usual desktop apps running). Details, procedures and every run:
[docs/results.md](docs/results.md).

| Claim | Result | Target |
|---|---|---|
| Sustained throughput | **10,000 pings/s for 10 minutes** (5,980,481 accepted, 0 rejected), flat lag, 3 consumers | 10k/s |
| Map freshness at 10k/s (browser, `now - recorded_at`) | p95 **0.99 s**, p99 1.80 s (580k samples) | p95 < 2 s |
| Geofence alert latency at 10k/s (`recorded_at` to publish) | p95 **0.97 s**, p99 1.48 s | p95 < 5 s |
| Map freshness / alert latency at 500 pings/s | p95 0.48 s / 0.24 s | |
| Zero loss under consumer crashes | 4 runs x 500,000 pings, 10-12 hard kills each, 28 crashes injected right after the database commit: **0 missing, 0 duplicate rows** | 0 |
| Failure drills (consumer, one of 3 consumers, ingest, Redpanda, Postgres for 30 s, Redis, mapapi, poison record) | 8 of 8: **0 missing, 0 duplicates, 0 unpublished alerts**; the poison record dead-lettered | 0 |
| Alerts exactly once | 0 repeated transitions and 0 unpublished alerts in every run | 0 |
| Trips | recomputed from raw pings: every sampled trip matched, distance difference 0.000% | |

![Grafana during 10,000 pings/s for 10 minutes with three consumers](docs/img/grafana-10k-targets.png)

The dashboard during the sustained 10k/s run ([whole dashboard](docs/img/grafana-10k-full.png)). The
latency graphs start high because the run began with a burst: every vehicle's first ping counts as entering
whatever fence it starts in. The 5-minute alert window carries that burst for 5 minutes.

One consumer also carries 10k/s with flat lag, but its freshness p95 was 2.07 s, just over the target. The
bottleneck is its serial poll, write, commit loop, and three consumers fix it. The drills found and fixed one
bug: a burst of alerts could get a healthy browser dropped as a slow client
([ADR-0006](docs/adr/0006-map-fan-out.md)).

## Running it

Requires Docker Desktop (Compose v2), Go 1.25, and Python 3.14 (the simulator uses `uuid.uuid7()`).
Run everything from the repository root unless noted.

```sh
cp .env.example .env                 # then set POSTGRES_PASSWORD and GRAFANA_ADMIN_PASSWORD
docker compose up -d --wait          # Redpanda (+ topic setup), Console, TimescaleDB, Redis, Prometheus, Grafana

go build -o bin/ ./cmd/...           # bin/ingest, bin/consumer, bin/mapapi (.exe on Windows)
```

Start the three services, one terminal each (they read `.env` from the working directory):

```sh
./bin/ingest        # POST /pings on 127.0.0.1:8080
./bin/consumer      # metrics on 127.0.0.1:9101; start more with CONSUMER_METRICS_ADDR=127.0.0.1:9102 etc.
                    # (one is enough at 1k/s; run three for 10k/s)
./bin/mapapi        # the live map on http://127.0.0.1:8090
```

Then the simulator, from `simulator/` (`python3` on Linux and macOS, `py` on Windows):

```sh
cd simulator
python3 -m fleet_sim --vehicles 1000 --rate 1 --duration 600 --ack-log ../tmp/acks.txt
python3 -m fleet_sim --help                  # rate, batch size, workers, --count, --seed, --dry-run
```

Open <http://127.0.0.1:8090> for the map, and Grafana at <http://localhost:3000> (user `admin`): the
**fleet-stream** dashboard is provisioned automatically. In Prometheus (<http://localhost:9090/targets>), the
consumer targets on ports 9102 and 9103 show as down until you start a second and third consumer.

| Service | Address |
|---|---|
| Map (mapapi) | <http://127.0.0.1:8090> |
| Ingest API | `127.0.0.1:8080`: `POST /pings`, `/healthz`, `/readyz`, `/metrics` |
| Consumer | `127.0.0.1:9101`: `/healthz`, `/metrics` |
| Grafana | <http://localhost:3000> |
| Prometheus | <http://localhost:9090> |
| Redpanda Console | <http://localhost:8081> |
| Redpanda Kafka API | `localhost:19092` (containers: `redpanda:9092`) |
| TimescaleDB | `localhost:5432` |
| Redis | `localhost:6379` |
| pprof (debugging) | `127.0.0.1:6060` ingest, `6061` consumer, `6062` mapapi |

Everything binds to `127.0.0.1`. `docker compose down -v` stops the stack and deletes all data, including
the topic; SQL init files only run on an empty volume.

### Tests and checks

```sh
gofmt -l . && go vet ./... && go test ./...          # unit tests, no stack needed
cd simulator && python3 -m unittest && cd ..          # includes the cross-language golden-file contract
scripts/e2e.sh                                        # end to end against the running stack (what CI runs);
                                                      # in Git Bash on Windows: PYTHON=py scripts/e2e.sh
```

`scripts/e2e.sh` builds and starts the services, sends traffic, hard-kills the consumer mid-run, checks
that every acknowledged ping is stored exactly once, and runs the integration tests. The PowerShell scripts
below are the longer experiments behind [docs/results.md](docs/results.md); they run on Windows.

| Script | What it does |
|---|---|
| [`scripts/e2e.sh`](scripts/e2e.sh) | End-to-end check with one consumer crash (CI) |
| [`scripts/crash-test.ps1`](scripts/crash-test.ps1) | Simulator with an ack log while consumers are hard-killed (optionally with fault injection), then verification |
| [`scripts/drills.ps1`](scripts/drills.ps1) | Failure drills: consumer, ingest, Redpanda, Postgres, Redis, mapapi, poison record |
| [`scripts/load-test.ps1`](scripts/load-test.ps1) | Rate ramp with per-step throughput, lag, latency and resources |
| [`scripts/verify.ps1`](scripts/verify.ps1) | Zero-loss and correctness checks for one ack log ([`verify.sql`](scripts/verify.sql)) |
| [`scripts/trips-crosscheck.sql`](scripts/trips-crosscheck.sql) | Recomputes trips from raw pings and compares them with the `trips` table |

## Repository layout

| Path | Contents |
|---|---|
| `cmd/` | One `main` per service (`ingest`, `consumer`, `mapapi`): configuration and wiring only |
| `internal/ingest` | Batch ingest API handler |
| `internal/consumer` | Batch processing: dedupe, vehicle state, alerts, trips, Redis, outbox, sweeper |
| `internal/mapapi` | WebSocket fan-out hub and HTTP API, with the browser map embedded (`web/`) |
| `internal/ping`, `vstate`, `geofence`, `live` | Domain: the event schema, the alert and trip state machine, geofences, Redis keys and messages |
| `internal/service`, `connect`, `env` | Shared runtime: logging, HTTP serving, connections, configuration |
| `simulator/` | Python vehicle simulator (standard library only) |
| `deploy/` | Mounted config: SQL init, Redpanda topic setup, geofences, Prometheus, Grafana provisioning and dashboard |
| `scripts/` | End-to-end check, crash test, drills, load test and verification |
| `docs/` | Architecture decision records and measured results |

## Decisions

| ADR | Decision |
|---|---|
| [0001](docs/adr/0001-why-redpanda.md) | Redpanda as the event log, used only through the Kafka protocol |
| [0002](docs/adr/0002-ping-schema-and-event-id.md) | Ping schema v1: client-generated UUIDv7 `event_id`, strict JSON |
| [0003](docs/adr/0003-batch-ingest-api.md) | Batch ingest API: all-or-nothing batches, retried whole |
| [0004](docs/adr/0004-geofence-state-in-the-batch-transaction.md) | Geofence state in Postgres, one transaction per batch, transactional outbox |
| [0005](docs/adr/0005-trips.md) | Trips: per-vehicle state machine, sweeper guarded by an advisory lock |
| [0006](docs/adr/0006-map-fan-out.md) | Map feed: Redis Pub/Sub fan-out, 250 ms coalescing, drop slow clients |

## Known limitations

- **One broker, replication factor 1.** "Zero lost events" is proven against consumer, ingest, Redis and
  Postgres failures, and a Redpanda restart, not against losing the broker's disk.
- **No authentication** anywhere: every port binds to localhost instead.
- **Freshness assumes one clock.** The browser computes `now - recorded_at`, which is only meaningful
  because the simulator and the browser run on the same machine.
- **OpenStreetMap tiles are for light use.** Fine for local development; a deployment needs its own tiles
  or a tile provider.
- **The sweeper uses the server clock** against device timestamps, so a consumer more than 10 minutes behind
  can split a trip in two (ADR-0005).
- **Late pings are stored but don't change state.** A ping that arrives after a newer one of the same
  vehicle, in a later batch, is kept in history but skipped for alerts and trips (0.03% of pings at 10k/s,
  `consumer_late_pings_total`).
- **Geofences are simple polygons** with flat lon/lat geometry: no holes, no MultiPolygons.
- **Fault injection** (`CONSUMER_FAULT_CRASH_AFTER_STORE`) is compiled into the consumer for the crash test.
  It is off unless set.

## What I'd do next

- **Three brokers with replication factor 3,** so an acknowledged ping survives losing a disk, which is the
  one failure the current setup can't survive.
- **Protobuf with a schema registry,** once other teams consume the topic: generated types and broker-side
  schema checks instead of hand-kept Go and Python structs (the switch criteria are in ADR-0002).
- **Authentication** on the ingest API (per-device tokens) and the map (sessions), because both accept
  anything from localhost today.
- **PostGIS** for geofences, for real geometry (holes, multipolygons, geodesic distance) and spatial
  indexes once there are thousands of fences.
- **TimescaleDB compression** on chunks older than a day, which typically shrinks GPS history around 10x.
- **Kubernetes,** with the consumer as a Deployment scaled on lag, up to the 12-partition limit.

## Contributing

Changes go through pull requests into `develop`, then `develop` into `preprod`, then `preprod` into `main`;
only `hotfix/*` branches may go straight to `main`, and only the code owner opens pull requests into
`preprod` and `main`. Every pull request needs passing CI and a review from the code owner. See
[CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE)

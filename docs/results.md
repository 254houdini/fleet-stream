# Results

Measured on 2026-11-29 and 2026-11-30 on the development machine: Windows 11, 4 CPUs, 7.9 GB of RAM, and
Docker Desktop with 3.76 GiB.
The Go services and the simulator ran on the host; Redpanda, TimescaleDB, Redis, Prometheus and Grafana ran
in Docker with the memory limits in `docker-compose.yml`. The map was a headless Microsoft Edge 158 window on
the same machine, which shares the simulator's clock (freshness depends on that).

Every run started from `docker compose down -v`, so each run's counts are its own.

## Zero loss under consumer crashes

Procedure: [`scripts/crash-test.ps1`](../scripts/crash-test.ps1). The simulator sends 500,000 pings (1,000
vehicles x 2 pings/s, about 250 s) and records the `event_id` of every ping the API acknowledged. Meanwhile
the script kills a consumer every 10-30 s with `Stop-Process -Force` (no shutdown code runs) and starts it
again. When lag is 0, [`scripts/verify.ps1`](../scripts/verify.ps1) runs the checks in
[`scripts/verify.sql`](../scripts/verify.sql).

Runs C and D also used fault injection (`CONSUMER_FAULT_CRASH_AFTER_STORE=0.01`, testing only): with 1%
probability per batch the consumer exits right after the database commit, before Redis, the outbox and the
offset commit. That is the worst place to crash, and random hard kills rarely land in it: runs A and B show
no replays at all.

| Run | Consumers | Session timeout | Hard kills | Fault crashes | Acked | Missing | Duplicate rows | Replays absorbed | Repeated alert transitions | Unpublished alerts | Overlapping trips |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A | 1 | 45 s (franz-go default) | 10 | 0 | 500,000 | **0** | **0** | 0 | 0 | 0 | 0 |
| B | 1 | 10 s | 10 | 0 | 500,000 | **0** | **0** | 0 | 0 | 0 | 0 |
| C | 1 | 10 s | 10 | 4 | 500,000 | **0** | **0** | ~7,400 | 0 | 0 | 0 |
| D | 3 | 10 s | 12 | 24 | 500,000 | **0** | **0** | ~5,300 | 0 | 0 | 0 |

- *Missing* is acknowledged IDs with no row in `pings`. *Duplicate rows* is `count(*) - count(DISTINCT event_id)`.
- *Replays absorbed* is the consumer's `consumer_records_total{result="duplicate"}` over the run: records
  delivered again after a crash, already stored, and skipped by `ON CONFLICT DO NOTHING`. It is approximate,
  because a consumer killed between two Prometheus scrapes loses its last few seconds of counts.
- *Topic records vs rows* was 500,000 = 500,000 in every run. A consumer replay
  re-reads records already on the topic, so it doesn't add records there; only a producer-side retry would.
  The consumer's duplicate counter is the evidence that replays happened and were absorbed.

### What run A found

With franz-go's default 45 s session timeout, a hard-killed consumer stays in the group for 45 s.
The restarted consumer can't be given partitions until the coordinator gives up on the dead member, and
the script kills it again before that happens. During run A, lag grew at the full input rate, to 388,000
records, and nothing was processed until the kills stopped. No data was lost, but in production repeated
crashes would stop all progress. The consumer now uses a 10 s session timeout (`CONSUMER_SESSION_TIMEOUT`,
3 s heartbeats). In runs B-D, lag between kills stayed around 1,000 records (half a second of input).

After the last kill in run A, the restarted consumer got its partitions 80 s later (the 45 s session timeout
plus the rebalance). Its log then shows 61,000-75,000 pings inserted per 5-second interval while it drained
the backlog: **12,000-15,000 pings/s from one consumer** with full 5,000-record batches, including the
geofence, trip and Redis work. That is the consumer's catch-up capacity on this machine, measured before
the load test.

## Latency at a steady 500 pings/s

A 20-minute run: 1,000 vehicles at 0.5 Hz (`--rate 0.5 --seed 21`), one consumer, and the map open in a
headless Edge window. Percentiles come from the Prometheus histograms over the 10 steady minutes
(10:12-10:22 UTC, after warm-up), aggregated across the run rather than averaged per minute.

| Measure | Samples | p50 | p95 | p99 | Target |
|---|---|---|---|---|---|
| Map freshness (browser: `now - recorded_at` when a marker is drawn) | 299,661 | 0.23 s | **0.48 s** | 0.57 s | p95 < 2 s |
| mapapi send (`recorded_at` to the WebSocket write) | | 0.23 s | 0.48 s | 0.57 s | |
| Consumer store (`recorded_at` to the database commit) | | 0.09 s | 0.24 s | 0.41 s | |
| Alert latency (`recorded_at` to the Redis publish) | 247 | 0.10 s | **0.24 s** | 0.43 s | p95 < 5 s |
| Ingest request (one batch, HTTP in to 200 out, including acks=all) | | 0.016 s | 0.038 s | 0.054 s | |

Freshness is mostly the simulator's own batching (up to 50 ms) plus the map's 250 ms frame interval: the
p50 sits right at that frame interval. No map client was dropped as slow.

**What happened at 13:23 local time.** Thirteen minutes in, the consumer died with
`runtime: VirtualAlloc of 8192 bytes failed with errno=1455` / `fatal error: out of memory`. Error 1455 is
Windows' "paging file is too small": the machine as a whole hit its commit limit. The C: drive had about
250 MB free, so the page file couldn't grow. It wasn't the consumer leaking: its resident memory never went
above 26 MB, and its heap stayed under 12 MB. In the minute before the crash, store p95 rose to 9 s as the
machine ran out of memory. Those minutes are excluded from the table above.

The simulator kept sending and the API kept accepting, because ingest only needs Redpanda. When the
consumer restarted the next day, lag was 164,535 records, about 5.5 minutes of input. It drained in about 15 s,
and the restart replayed about 750 records that had been stored but whose offsets weren't committed. That
made it an unplanned crash test, and the run still verified clean:

| Acked | Missing | Duplicate rows | Repeated alert transitions | Unpublished alerts | Overlapping trips | Topic records - rows |
|---|---|---|---|---|---|---|
| 587,918 | **0** | **0** | 0 | 0 (of 607) | 0 | 250 |

The 250 extra topic records came from the simulator's 8 retried batches: the API had stored a batch, the
reply was lost, and the simulator resent the same `event_id`s. This is the producer-side duplicate that
the topic-records check looks for, and `ON CONFLICT DO NOTHING` absorbed it.

The trip sweeper uses the server's clock, so a minute after the restart it closed all 997 trips that had
been open since the run stopped, because none had a ping for more than 10 minutes.

## Load test: ramp to 10,000 pings/s

Procedure: [`scripts/load-test.ps1`](../scripts/load-test.ps1). 1,000 vehicles, with the per-vehicle rate
raised at each step: 1k, 2.5k, 5k, 7.5k, then 10k pings/s for 3 minutes each, and then 10k/s for 10
minutes. One Python simulator process per 4,000 pings/s, each with its own vehicle range. Every run
started from `docker compose down -v`, with the map open in headless Edge.

The machine was also running other things: VS Code, Ollama (4.3 GB), KiCad and Docker Desktop. With 7.9 GB
of RAM, the committed memory was 21.5 of 23.1 GB at the start of the run. These numbers are therefore a
floor for this design, not a ceiling.

### One consumer (the default configuration)

| Step | Target/s | Simulators | Accepted/s | Stored/s | Lag at end | Store p95 | Freshness p95 | Alert p95 |
|---|---|---|---|---|---|---|---|---|
| ramp | 1,000 | 1 | 973 | 950 | 0 | 0.24 s | 0.48 s | 0.25 s |
| ramp | 2,500 | 1 | 2,476 | 2,422 | 0 | 0.41 s | 0.49 s | 0.24 s |
| ramp | 5,000 | 2 | 4,797 | 4,926 | 0 | 1.41 s | 1.79 s | 1.00 s |
| ramp | 7,500 | 2 | 7,302 | 7,198 | 0 | 1.89 s | 1.88 s | 1.87 s |
| ramp | 10,000 | 3 | 9,893 | 9,771 | 0 | 2.89 s | 2.20 s | 2.91 s |

Ramp rows are the script's output: rates and p95s over the last 120 s of each step. "Lag at end" is read
after the simulators stop, so it shows that the backlog drained, not how big it got.

The sustained 10 minutes at 10k/s, over the whole window:

| Measure | Result | Target |
|---|---|---|
| Accepted | 5,994,213 pings in 600 s (9,999/s); 0 rejected, 0 failed, 0 retries | |
| Stored | 10,020/s | keeps up |
| Lag | flat: about 18k, 12k and 15k records on average over each third of the run; peak 39,128 | doesn't grow |
| Freshness p50 / p95 / p99 | 1.34 s / **2.07 s** / 3.38 s (545,914 samples) | p95 < 2 s: **just missed** |
| Alert latency p50 / p95 / p99 | 1.48 s / **2.59 s** / 3.99 s | p95 < 5 s: met |
| Ingest request p95 | 0.075 s | |
| Slow map clients dropped | 0 | |

**The bottleneck is the single consumer's serial loop, not a resource.** Each cycle is poll, then one
database transaction, then Redis, the outbox and the offset commit, one after another. The stage histograms
over the sustained run:

| Stage | p50 | p95 |
|---|---|---|
| db (pings + state + alerts + trips, one transaction) | 0.33 s | 0.49 s |
| decode + validate | 0.07 s | 0.10 s |
| redis | 0.012 s | 0.040 s |
| outbox | 0.004 s | 0.019 s |
| offset commit | 0.008 s | 0.023 s |

The consumer ran 2.6 batches/s with a median of 3,392 records, so each cycle took about 0.4 s and was
mostly the database write. The consumer itself used 22% of one core. TimescaleDB, sampled during the run,
used 80% of one core out of four, and Redpanda 10%. Nothing was saturated. A record simply waits in the
topic while the previous batch is written, and then for its own batch to be written. At about 10k/s that
adds roughly a second to every ping. That probably also explains the jump in store and freshness p95
between 2.5k and 5k/s, but the per-step stage histograms weren't kept, because `down -v` before the next
run also deleted the Prometheus volume. Throughput didn't run out: lag stayed flat for 10
minutes. One consumer meets the throughput goal and narrowly misses the freshness target.

### Three consumers (one change: the number of consumers)

The same sustained run, 10k/s for 10 minutes from an empty stack, with three consumers in the group, each
owning 4 of the 12 partitions. Nothing else changed.

| Measure | 1 consumer | **3 consumers** | Target |
|---|---|---|---|
| Accepted | 5,994,213 (9,999/s) | 5,980,481 (10,000/s); 0 rejected, 0 failed, 0 retries | |
| Stored | 10,020/s | 10,021/s | keeps up |
| Lag, average per third of the run | 18k, 12k, 15k | 5.9k, 4.2k, 4.1k | doesn't grow |
| Peak lag | 39,128 | 17,505 | |
| Store p50 / p95 / p99 | 1.52 / 2.96 / 4.66 s | 0.49 / 0.98 / 1.77 s | |
| Freshness p50 / p95 / p99 | 1.34 / 2.07 / 3.38 s | 0.67 / **0.99** / 1.80 s | p95 < 2 s: **met** |
| Alert latency p50 / p95 / p99 | 1.48 / 2.59 / 3.99 s | 0.58 / **0.97** / 1.48 s | p95 < 5 s: met |
| Ingest request p95 | 0.075 s | 0.098 s | |
| Batches/s, median batch | 2.6, 3,392 records | 17.1, 624 records | |
| db stage p50 / p95 | 0.33 / 0.49 s | 0.17 / 0.25 s | |
| Slow map clients dropped | 0 | 0 | |

CPU and memory, sampled during the 3-consumer run (100% = one core of four):

| Process | CPU | Memory |
|---|---|---|
| TimescaleDB | 173% | 431 MiB of 768 MiB |
| Consumers (3 together) | 40% | |
| Ingest | 25% | |
| Simulators (3 together) | 19% | |
| Redpanda | 13% | 596 MiB of 1 GiB |
| Redis | 8% | 7 MiB |
| mapapi | 4% | |

Lag peaked at 17,505 records during the run. A single sample read 31,681 as the simulators stopped, and the
next scrape was back near 0. The cause isn't known. It is visible in the full dashboard
([`docs/img/grafana-10k-full.png`](img/grafana-10k-full.png)), and it didn't recur in the steady part of the
run.

![Grafana during the 3-consumer 10k/s run](img/grafana-10k-targets.png)

After the run, `pings` held exactly 5,980,481 rows, one per accepted ping, with 0 duplicates. All 315 alerts
were published. The database was 1.5 GB.

**Verdict: 10,000 pings/s is sustained for 10 minutes with flat lag, and all latency targets are met, with
three consumers.** Splitting the work three ways made each batch smaller and let three transactions run at
once, which halved the per-batch database time and cut the wait in the topic. The next limit is
TimescaleDB, which is the only process using more than half a core. The next things to try, in order: more
consumers (up to 12, while Postgres has idle cores), then `COPY` into a staging table instead of `unnest`.
Redpanda's memory isn't the constraint (596 MiB of 1 GiB at 10k/s), so ADR-0001's revisit condition didn't
come up.

### Late pings: stored, not applied to state

The trips cross-check after the 3-consumer run matched 25 of 25 trips with 0.000% distance difference.
But each trip in the table had 1-8 fewer moving pings than the raw recomputation, out of about 5,980.
Each simulator sends with 6 parallel workers, so at 10 pings/s per vehicle a newer batch sometimes reaches
the topic before an older one. Per vehicle, 25-33 pings landed at a higher offset than a newer ping of the
same vehicle. When both are in the same consumer batch, `vstate.Apply` sorts them and nothing is lost. When
the older one lands in a later batch, it is stored in `pings` but not applied to the vehicle's state,
because state never moves backwards. Skipping one point on a nearly straight path leaves the distance
unchanged. That is the design (ADR-0005), and real devices behave the same way, but it wasn't visible. The
consumer now exports it as `consumer_late_pings_total`: 181 of 580,000 pings (0.03%) in a 60-second 10k/s
probe.

## Failure drills

Procedure: [`scripts/drills.ps1`](../scripts/drills.ps1). Each drill runs the simulator for 90 s at
1,000 pings/s with an ack log, causes the failure 20 s in, restores it, waits for lag 0, and then checks that
every acknowledged ping is stored exactly once. The consumer runs under a small supervisor that restarts it
when it exits, as a service manager would. Recovery is from Prometheus' lag series (5 s scrapes, so
±5 s): the peak, and when lag was back to its pre-drill level (under 2,000 records, two seconds of input).

| Drill | Acked | Missing | Duplicate rows | Unpublished alerts | Dead-lettered | Peak lag | Back to normal |
|---|---|---|---|---|---|---|---|
| Consumer hard kill | 90,000 | **0** | 0 | 0 | 0 | 7,804 | 14 s after the kill |
| One of 3 consumers killed for 30 s | 89,993 | **0** | 0 | 0 | 0 | 9,357 | 34 s after the kill |
| Ingest killed for 5 s | 78,069 | **0** | 0 | 0 | 0 | 356 (none) | no lag effect |
| Redpanda restart | 86,067 | **0** | 0 | 0 | 0 | 2,732 | 12 s after the restart |
| Postgres stopped for 30 s | 90,000 | **0** | 0 | 0 | 0 | 33,221 | 14 s after it was started again |
| Redis restart | 90,000 | **0** | 0 | 0 | 0 | 104 (none) | no lag effect |
| mapapi killed for 3 s | 90,000 | **0** | 0 | 0 | 0 | none | browser reconnected within 5 s |
| Poison record | 90,000 | **0** | 0 | 0 | **1** | none | partition kept flowing |

What each drill showed:

- **Consumer hard kill.** The supervisor restarted the consumer at once, and the new process got its
  partitions after the 10 s session timeout expired the dead member. Lag was about 10 s of input, and the
  backlog drained in seconds.
- **One of three.** The group rebalanced and the two survivors took over the dead consumer's partitions.
  When the third came back 30 s later, it rejoined in another rebalance.
- **Ingest killed.** The simulator got connection errors for about 6 s and retried 12 batches with their
  original `event_id`s. It generated fewer pings in this drill (78,069) because it pauses generating while
  a batch is stuck in retries. Every ping it was told was accepted is stored.
- **Redpanda restart.** Ingest returned 503 four times (`ingest_requests_total{code="503"}`) and the
  simulator retried those 4 batches. The consumer logged two failed offset commits and lost its partitions.
  It rejoined the group when the broker was back, and the batches whose commits failed were replayed and
  deduplicated.
- **Postgres outage.** The consumer retried the same batch (`batch failed, retrying the same batch` with
  backoff from 200 ms to 5 s) and committed nothing. Lag grew to the full 30 s of input. After Postgres
  started, the stuck batch went through and the backlog drained. The 1-minute `CONSUMER_RETRY_LIMIT` was
  not reached, so the consumer didn't need to exit.
- **Redis restart.** One batch failed with `redis positions: EOF` and succeeded on the retry. The restart
  empties Redis (there's no persistence), including the Lua script cache, and the consumer reloaded the
  script without an error surfacing. The NOSCRIPT path is tested directly in `internal/consumer/integration_test.go`
  with `SCRIPT FLUSH`. Alerts were unaffected, because they live in Postgres.
- **mapapi restart.** The browser lost its connection, reconnected within one scrape interval, and
  resynced from a new snapshot: `mapapi_clients` went 1, 0, 1 within one 5 s scrape.
- **Poison record.** It went to `gps.pings.dlq` with the error and source headers (partition 3, offset
  61183), and that partition kept flowing. The error was `invalid character 'ï'` rather than `'o'`, because
  Windows PowerShell adds a UTF-8 BOM when it pipes text to a native command. It is still a record that can
  never be decoded.

### What the drills found

**A healthy browser was dropped when a burst of alerts arrived.** In the first poison-record run, mapapi
logged `dropped a slow client` 78 s after its restart. The headless Edge window was reading normally. At
that second, 60 alerts had been published at once, as the drill's new simulator run started. The five largest
one-second bursts in the drills (54-72 alerts) all came within 10 s of a drill's simulator starting. mapapi sent each alert as its own frame, and 60 frames don't fit
in a 32-frame client queue. The outbox publishes up to 500 alerts at once after an outage, so this would
also happen in production. Alerts now go out batched in one `alerts` frame per 250 ms interval
([ADR-0006, Updates](adr/0006-map-fan-out.md)), and `TestAlertBurstIsBatchedNotDropped` checks it. After the
fix, the mapapi-restart and poison-record drills were rerun. Bursts of 57 and 50 alerts in one second went
through, `mapapi_clients_dropped_total` stayed at 0, and both drills verified clean (88,430 and 90,000
acked, 0 missing).

**The drill script itself had a bug.** Windows PowerShell 5.1 turns a native command's stderr into an
error when output is redirected, and `docker compose` writes its progress to stderr. With
`$ErrorActionPreference = 'Stop'`, the first `docker compose restart` aborted the script. Compose calls now
go through `Invoke-Compose`, which checks the exit code instead. The first three drills ran before the fix,
and the remaining five ran after it.

## Trips cross-check

[`scripts/trips-crosscheck.sql`](../scripts/trips-crosscheck.sql) recomputes trips for 25 sampled vehicles
from the raw `pings` table with a gaps-and-islands query, and compares them with the `trips` table.

| Data | Raw trips | Table trips | Matched | Max ping-count difference | Max distance difference |
|---|---|---|---|---|---|
| After crash run D (12 kills, 24 fault crashes) | 25 | 25 | 25 | 0 | 0.000% |
| After the 20-minute run, before the sweeper closed the open trips | 29 | 29 | 29 | 0 | 0.000% |
| After 10k/s for 10 minutes with 3 consumers (all trips still open) | 25 | 25 | 25 | 8 (late pings, see the load test) | 0.000% |

For the trips the consumer had already closed after a stop, end times matched the raw `last_moving_at`
exactly, with a maximum difference of 0 s.

## From scratch, following the README

The repository's files were copied into an empty folder, exactly as a clone would have them: no `.env`,
no `bin/`, no `tmp/`. Then the README was followed and nothing else: copy `.env.example` to `.env`, set
the two passwords, `docker compose up -d --wait`, build and start the three services, run the simulator for
60 s. The map served all 1,000 vehicles, Grafana accepted the new password and showed the dashboard, every
running service's Prometheus target was up, and `verify.ps1` found 60,000 acknowledged pings, 60,000
stored and 0 missing.

The check found two bugs, both fixed:

- The README's simulator command (`--ack-log ../tmp/acks.txt`) failed with `FileNotFoundError`, because a
  fresh clone has no `tmp/` folder. The simulator now creates the ack log's folder
  (`tests/test_runner.py`).
- `TestIntegrationSnapshotThenStream` failed unless a simulator happened to be sending. It now publishes
  its own position messages to Redis, so the integration tests need only the stack and mapapi.

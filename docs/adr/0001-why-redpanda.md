# ADR-0001: Use Redpanda as the event log

- **Status:** Accepted (2026-11-30, after the load test and failure drills)
- **Date:** 2026-11-27

## Context

GPS pings flow from the ingest API to a consumer that deduplicates them, checks geofences and writes to
TimescaleDB and Redis. Between the two we need a durable log. The requirements that shape the choice:

- **Zero lost events.** A ping acknowledged by the ingest API must survive a consumer crash. The consumer must
  be able to resume from the last committed position and replay anything it hadn't finished (at-least-once).
- **Per-vehicle ordering.** Trips and geofence enter/exit events depend on the order of a vehicle's pings.
  Ordering across different vehicles doesn't matter.
- **10,000 events/sec** sustained, with enough headroom that the log isn't the bottleneck.
- **Horizontal consumers.** It should be possible to add consumer instances and split the work between them.
- **$0, local, Docker Compose,** on a development machine where Docker has about 4 GB of RAM in total, shared
  with TimescaleDB, Redis, Prometheus and Grafana.
- **Portfolio value.** The Kafka protocol (topics, partitions, consumer groups, offsets) is the industry
  standard for this kind of pipeline, so experience with it carries over to most streaming jobs.

## Options considered

**Apache Kafka (KRaft mode).** The reference implementation of the Kafka protocol, Apache 2.0 licensed.
Since Kafka 4.0 it runs without ZooKeeper, so a single-node setup is one container. It runs on the JVM, so on
a 4 GB machine the heap and page cache have to be sized carefully.

**Redpanda.** A Kafka-API-compatible broker written in C++. A single binary with no JVM and no ZooKeeper,
with Raft-based replication built in. It has a mode for development containers, and its memory and CPU use can be
capped with flags. Existing Kafka clients work unchanged. It also bundles a schema registry and an HTTP proxy,
and Redpanda Console gives a web UI for topics, consumer groups and lag.
The Community Edition is free but **source-available, not open source**: its licence forbids offering
Redpanda to others as a commercial streaming service. That doesn't affect a self-hosted project.

**NATS JetStream.** Very lightweight and Apache 2.0 licensed, with durable streams and consumers. It doesn't speak
the Kafka protocol, and its model (subjects, not partitions with keys) would need a different design for
per-vehicle ordering and consumer scaling. It's less transferable to the typical Kafka-based job.

**Redis Streams.** Redis is already in the stack, so this adds no new component. But Redis keeps data in memory, so
durability depends on its persistence settings. Using one Redis for both the event log and the last-position cache
also mixes two very different workloads in one process. That's a poor fit for "zero lost events".

## Decision

Use **Redpanda** (single node, Community Edition) as the event log, accessed **only through the Kafka protocol**.

- Topic `gps.pings`, **12 partitions**, message key `vehicle_id`. The key sends every ping from one vehicle to
  the same partition, which gives per-vehicle ordering.
- Producer (ingest API): `acks=all` with idempotence enabled. The API returns success only after the broker
  has acknowledged the write.
- Consumer: a consumer group that commits offsets **after** the database and Redis writes succeed. A crash
  replays the uncommitted messages, and the duplicates are absorbed by idempotent writes keyed on `event_id`.

## Consequences

- **Easier:** one small container to run, low and cappable memory use, a free web UI for watching lag, and
  standard Kafka client libraries in Go.
- **Swappable:** because services only use the Kafka protocol, switching to Apache Kafka later is a deployment
  change, not a code change. The Go code must not use any Redpanda-only API, to keep this true.
- **Limit:** 12 partitions means at most 12 consumer instances in the group can do useful work. Increasing the
  partition count later re-maps keys to partitions, which breaks per-vehicle ordering during the change.
- **Single node:** replication factor 1. "Zero lost events" is therefore proven against consumer and
  application crashes, not against losing the broker's disk. A production deployment would need at least
  3 brokers with a replication factor of 3.
- **Licence:** fine for this project. It would need a review before building a commercial hosted service on it.

## Validation

- A produce/consume smoke test shows messages with the same key land in the same partition.
- Crash test: kill the consumer mid-run and verify that every `event_id` sent appears in TimescaleDB exactly once.
- Record Redpanda's memory use (`docker stats`) at 10,000 events/sec. If it can't sustain that within its
  memory cap on this machine, revisit this ADR.
- **Result:** at 10,000 pings/s for 10 minutes, Redpanda used 596 MiB of its 1 GiB limit and 13% of one core; the revisit condition wasn't met. 0 missing pings after every crash test and drill, including a Redpanda restart. [Load test](../results.md#load-test-ramp-to-10000-pingss), [crash tests](../results.md#zero-loss-under-consumer-crashes).

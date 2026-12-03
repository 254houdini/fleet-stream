// Command consumer reads gps.pings in a consumer group. Per batch it dead-letters poison records,
// stores pings, vehicle state, alerts and trips in one transaction, updates Redis, publishes the alert
// outbox, and only then commits offsets.
package main

import (
	"context"
	"math/rand/v2"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Jason-Omondi/fleet-stream/internal/connect"
	"github.com/Jason-Omondi/fleet-stream/internal/consumer"
	"github.com/Jason-Omondi/fleet-stream/internal/env"
	"github.com/Jason-Omondi/fleet-stream/internal/geofence"
	"github.com/Jason-Omondi/fleet-stream/internal/service"
	"github.com/Jason-Omondi/fleet-stream/internal/vstate"
)

func main() {
	log := service.Setup("consumer")

	var cfg env.Reader
	brokers := cfg.List("REDPANDA_BROKERS")
	topic := cfg.String("PINGS_TOPIC")
	dlqTopic := cfg.String("DLQ_TOPIC")
	group := cfg.StringOr("CONSUMER_GROUP", "fleet-consumer")
	metricsAddr := cfg.String("CONSUMER_METRICS_ADDR")
	pollMax := cfg.Int("CONSUMER_POLL_MAX", 5000)
	retryLimit := cfg.Duration("CONSUMER_RETRY_LIMIT", time.Minute)
	pgURL := cfg.PostgresURL()
	redisAddr := cfg.String("REDIS_ADDR")
	fencesPath := cfg.String("GEOFENCES_FILE")
	pprofAddr := cfg.StringOr("CONSUMER_PPROF_ADDR", "")
	trips := vstate.Config{
		MovingKPH:    cfg.Float("TRIP_MOVING_KPH", vstate.DefaultConfig.MovingKPH),
		StopAfter:    cfg.Duration("TRIP_STOP_AFTER", vstate.DefaultConfig.StopAfter),
		MinDistanceM: cfg.Float("TRIP_MIN_DISTANCE_M", vstate.DefaultConfig.MinDistanceM),
		MinPings:     vstate.DefaultConfig.MinPings,
	}
	idleTimeout := cfg.Duration("TRIP_IDLE_TIMEOUT", 10*time.Minute)
	// How long the group waits for a crashed member before reassigning its partitions.
	sessionTimeout := cfg.Duration("CONSUMER_SESSION_TIMEOUT", 10*time.Second)
	faultCrash := cfg.Float("CONSUMER_FAULT_CRASH_AFTER_STORE", 0) // testing only
	if err := cfg.Err(); err != nil {
		service.Fatal(log, "invalid configuration", err)
	}

	ctx, stop := service.SignalContext()
	defer stop()

	fences, err := geofence.Load(fencesPath)
	if err != nil {
		service.Fatal(log, "loading geofences", err)
	}

	startCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	pool, err := connect.Postgres(startCtx, pgURL)
	if err != nil {
		service.Fatal(log, "connecting to postgres", err)
	}
	defer pool.Close()
	rdb, err := connect.Redis(startCtx, redisAddr)
	if err != nil {
		service.Fatal(log, "connecting to redis", err)
	}
	defer rdb.Close()
	liveCache, err := consumer.NewLive(startCtx, rdb, fences)
	if err != nil {
		service.Fatal(log, "redis setup", err)
	}
	client, err := connect.Kafka(startCtx, brokers,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(sessionTimeout),
		kgo.HeartbeatInterval(min(3*time.Second, sessionTimeout/3)),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			log.Info("partitions assigned", "partitions", m[topic])
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			log.Info("partitions revoked", "partitions", m[topic])
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
			log.Warn("partitions lost", "partitions", m[topic])
		}),
	)
	if err != nil {
		service.Fatal(log, "connecting to redpanda", err)
	}
	cancel()

	store := &consumer.PGStore{Pool: pool, Fences: fences, Trips: trips}
	proc := &consumer.Processor{
		Store: store, Live: liveCache, DLQ: client, DLQTopic: dlqTopic, Log: log,
		RetryLimit: retryLimit, AttemptTimeout: 30 * time.Second, Stats: &consumer.Stats{},
	}
	if faultCrash > 0 {
		log.Warn("FAULT INJECTION ON: will crash after database commits (testing only)", "probability", faultCrash)
		proc.CrashAfterStore = func() {
			if rand.Float64() < faultCrash {
				log.Warn("fault injection: crashing after the database commit")
				os.Exit(3)
			}
		}
	}

	bound, stopHTTP, err := service.Start(log, service.NewServer(metricsAddr, service.NewMux()), pprofAddr)
	if err != nil {
		service.Fatal(log, "listen", err)
	}

	// Alerts a crash left unpublished go out before anything new.
	if n, err := store.PublishOutbox(ctx, liveCache.PublishAlerts); err != nil {
		log.Warn("startup outbox pass failed; it runs again after the next batch", "err", err)
	} else if n > 0 {
		log.Info("published alerts left over from before the restart", "alerts", n)
	}

	go consumer.RunSweeper(ctx, log, store, idleTimeout)

	log.Info("consumer started", "group", group, "topic", topic, "metrics", bound,
		"geofences", len(fences.Fences), "poll_max", pollMax)
	err = consumer.Consume(ctx, log, client, proc, pollMax)

	// Leave the group cleanly. Nothing uncommitted is committed here, so after a failure the next
	// owner replays from the last successful batch.
	client.AllowRebalance()
	client.Close()
	stopHTTP(2 * time.Second)
	if err != nil {
		log.Error("exiting without committing the failed batch", "err", err)
		os.Exit(1)
	}
	log.Info("stopped")
}

// Command mapapi serves the live map and its WebSocket feed.
package main

import (
	"context"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Jason-Omondi/fleet-stream/internal/connect"
	"github.com/Jason-Omondi/fleet-stream/internal/env"
	"github.com/Jason-Omondi/fleet-stream/internal/geofence"
	"github.com/Jason-Omondi/fleet-stream/internal/live"
	"github.com/Jason-Omondi/fleet-stream/internal/mapapi"
	"github.com/Jason-Omondi/fleet-stream/internal/service"
)

func main() {
	log := service.Setup("mapapi")

	var cfg env.Reader
	addr := cfg.String("MAPAPI_ADDR")
	redisAddr := cfg.String("REDIS_ADDR")
	pgURL := cfg.PostgresURL()
	fencesPath := cfg.String("GEOFENCES_FILE")
	interval := cfg.Duration("MAPAPI_FRAME_INTERVAL", 250*time.Millisecond)
	pprofAddr := cfg.StringOr("MAPAPI_PPROF_ADDR", "")
	origins := strings.FieldsFunc(cfg.StringOr("MAPAPI_ALLOWED_ORIGINS", ""), func(r rune) bool { return r == ',' || r == ' ' })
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

	// One subscription per process; the hub copies each message to every browser.
	pubsub := rdb.Subscribe(ctx, live.PositionsChannel, live.AlertsChannel)
	defer pubsub.Close()
	if _, err := pubsub.Receive(startCtx); err != nil {
		service.Fatal(log, "redis subscribe", err)
	}
	cancel()

	hub := mapapi.NewHub(interval, 32, log)
	hubStop := make(chan struct{})
	go hub.Run(pubsub.Channel(redis.WithChannelSize(20000)), hubStop)

	srv := &mapapi.Server{Hub: hub, RDB: rdb, Pool: pool, Fences: fences, OriginPatterns: origins, Log: log}
	httpSrv := service.NewServer(addr, srv.Routes())
	httpSrv.WriteTimeout = 0 // WebSockets are long-lived; each write sets its own deadline
	bound, stopHTTP, err := service.Start(log, httpSrv, pprofAddr)
	if err != nil {
		service.Fatal(log, "listen", err)
	}
	log.Info("mapapi listening", "addr", "http://"+bound, "frame_interval", interval)

	<-ctx.Done()
	log.Info("shutting down")
	close(hubStop) // closes every client's queue, so their handlers return
	stopHTTP(5 * time.Second)
	log.Info("stopped")
}

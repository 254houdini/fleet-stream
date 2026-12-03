// Command ingest serves POST /pings: it validates a batch and answers once Redpanda has acknowledged it.
package main

import (
	"context"
	"net/http"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Jason-Omondi/fleet-stream/internal/connect"
	"github.com/Jason-Omondi/fleet-stream/internal/env"
	"github.com/Jason-Omondi/fleet-stream/internal/ingest"
	"github.com/Jason-Omondi/fleet-stream/internal/service"
)

func main() {
	log := service.Setup("ingest")

	var cfg env.Reader
	addr := cfg.String("INGEST_ADDR")
	brokers := cfg.List("REDPANDA_BROKERS")
	topic := cfg.String("PINGS_TOPIC")
	maxBatch := cfg.Int("INGEST_MAX_BATCH", 500)
	produceTimeout := cfg.Duration("INGEST_PRODUCE_TIMEOUT", 5*time.Second)
	pprofAddr := cfg.StringOr("INGEST_PPROF_ADDR", "")
	if err := cfg.Err(); err != nil {
		service.Fatal(log, "invalid configuration", err)
	}

	ctx, stop := service.SignalContext()
	defer stop()

	startCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	client, err := connect.Kafka(startCtx, brokers,
		kgo.DefaultProduceTopic(topic),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.RecordDeliveryTimeout(produceTimeout),
	)
	cancel()
	if err != nil {
		service.Fatal(log, "connecting to redpanda", err)
	}
	defer client.Close()

	mux := service.NewMux()
	mux.Handle("POST /pings", &ingest.Handler{
		Producer:       client,
		Topic:          topic,
		MaxBatch:       maxBatch,
		MaxBodyBytes:   1 << 20, // 500 pings are about 125 KB
		ProduceTimeout: produceTimeout,
		Log:            log,
		Now:            time.Now,
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := client.Ping(ctx); err != nil {
			http.Error(w, "redpanda unreachable: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ready\n"))
	})

	bound, stopHTTP, err := service.Start(log, service.NewServer(addr, mux), pprofAddr)
	if err != nil {
		service.Fatal(log, "listen", err)
	}
	log.Info("ingest listening", "addr", bound, "topic", topic, "max_batch", maxBatch)

	<-ctx.Done()
	log.Info("shutting down")
	stopHTTP(10 * time.Second) // in-flight requests finish their ProduceSync
	flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Flush(flushCtx); err != nil {
		log.Warn("flush", "err", err)
	}
	log.Info("stopped")
}

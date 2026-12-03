package mapapi

import (
	"runtime"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Jason-Omondi/fleet-stream/internal/service"
)

var (
	clientsGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "mapapi_clients",
		Help: "Connected WebSocket clients.",
	})
	framesSent = promauto.NewCounter(prometheus.CounterOpts{
		Name: "mapapi_frames_sent_total",
		Help: "Frames queued to clients (one per client per frame).",
	})
	clientsDropped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "mapapi_clients_dropped_total",
		Help: "Clients dropped because their send buffer was full.",
	})
	pingToSend = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "mapapi_ping_to_send_seconds",
		Help:    "Ping recorded_at to mapapi sending the frame that carries it.",
		Buckets: service.LatencyBuckets,
	})
	mapFreshness = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "map_freshness_seconds",
		Help:    "Ping recorded_at to the browser drawing it, as reported by the browser.",
		Buckets: service.LatencyBuckets,
	})
	_ = promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "mapapi_goroutines",
		Help: "Goroutines in mapapi; returns to its baseline after clients disconnect.",
	}, func() float64 { return float64(runtime.NumGoroutine()) })
)

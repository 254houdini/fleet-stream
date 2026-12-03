package consumer

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Jason-Omondi/fleet-stream/internal/service"
)

var (
	recordsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "consumer_records_total",
		Help: "Records processed, by result: inserted, duplicate (already stored) or dlq.",
	}, []string{"result"})

	// A subset of inserted, so a counter of its own: as a label it would be counted twice in sums.
	latePings = promauto.NewCounter(prometheus.CounterOpts{
		Name: "consumer_late_pings_total",
		Help: "New pings stored but not applied to vehicle state because a newer ping was applied first.",
	})

	batchDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "consumer_batch_duration_seconds",
		Help:    "Time per batch, by stage (decode, db, redis, outbox, commit).",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	}, []string{"stage"})

	batchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "consumer_batch_size",
		Help:    "Records per polled batch.",
		Buckets: []float64{1, 10, 50, 100, 250, 500, 1000, 2500, 5000, 10000},
	})

	pingToStore = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "consumer_ping_to_store_seconds",
		Help:    "Ping recorded_at to the commit that stored it.",
		Buckets: service.LatencyBuckets,
	})

	alertLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "alert_latency_seconds",
		Help:    "Ping recorded_at to the alert being published on Redis, by kind.",
		Buckets: service.LatencyBuckets,
	}, []string{"kind"})

	errorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "consumer_errors_total",
		Help: "Errors by stage (fetch, dlq, db, redis, outbox, commit, sweeper).",
	}, []string{"stage"})

	alertsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "consumer_alerts_total",
		Help: "Geofence alerts created, by kind.",
	}, []string{"kind"})

	tripsClosedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "consumer_trips_closed_total",
		Help: "Trips closed, by stop (seen in the pings) or sweeper (idle timeout).",
	}, []string{"by"})
)

// Known label values start at zero, so dashboards show 0 rather than "No data".
func init() {
	for _, r := range []string{"inserted", "duplicate", "dlq"} {
		recordsTotal.WithLabelValues(r)
	}
	for _, s := range []string{"fetch", "dlq", "db", "redis", "outbox", "commit", "sweeper"} {
		errorsTotal.WithLabelValues(s)
	}
	for _, k := range []string{"enter", "exit"} {
		alertsTotal.WithLabelValues(k)
		alertLatency.WithLabelValues(k)
	}
	for _, b := range []string{"stop", "sweeper"} {
		tripsClosedTotal.WithLabelValues(b)
	}
}

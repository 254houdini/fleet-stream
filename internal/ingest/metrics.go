package ingest

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var requestBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5}

var (
	requestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ingest_requests_total",
		Help: "POST /pings requests by HTTP status code.",
	}, []string{"code"})

	pingsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ingest_pings_total",
		Help: "Pings received, by result (accepted or rejected).",
	}, []string{"result"})

	requestDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "ingest_request_duration_seconds",
		Help:    "Time to handle one POST /pings request.",
		Buckets: requestBuckets,
	})

	produceDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "ingest_produce_duration_seconds",
		Help:    "Time for Redpanda to acknowledge one batch.",
		Buckets: requestBuckets,
	})
)

// Known label values start at zero, so dashboards show 0 rather than "No data".
func init() {
	for _, c := range []string{"200", "400", "413", "415", "500", "503"} {
		requestsTotal.WithLabelValues(c)
	}
	for _, r := range []string{"accepted", "rejected"} {
		pingsTotal.WithLabelValues(r)
	}
}

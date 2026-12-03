package consumer

import (
	"log/slog"
	"sync"
	"time"
)

// Stats accumulates counts for the periodic progress log line.
type Stats struct {
	mu                                sync.Mutex
	inserted, duplicates, dlq, alerts int
	totalInserted, totalDup, totalDLQ int
	lastLog                           time.Time
}

func (s *Stats) add(inserted, duplicates, dlq, alerts int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inserted += inserted
	s.duplicates += duplicates
	s.dlq += dlq
	s.alerts += alerts
}

// MaybeLog writes one summary line at most every interval.
func (s *Stats) MaybeLog(log *slog.Logger, interval time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Since(s.lastLog) < interval {
		return
	}
	if s.inserted+s.duplicates+s.dlq > 0 {
		s.totalInserted += s.inserted
		s.totalDup += s.duplicates
		s.totalDLQ += s.dlq
		log.Info("progress", "inserted", s.inserted, "duplicates", s.duplicates, "dlq", s.dlq, "alerts", s.alerts,
			"total_inserted", s.totalInserted, "total_duplicates", s.totalDup, "total_dlq", s.totalDLQ)
	}
	s.inserted, s.duplicates, s.dlq, s.alerts = 0, 0, 0, 0
	s.lastLog = time.Now()
}

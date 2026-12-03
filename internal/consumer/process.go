// Package consumer turns polled records into stored pings, vehicle state, alerts and trips (ADR-0004,
// ADR-0005), keeps Redis current, and publishes the alert outbox.
package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Jason-Omondi/fleet-stream/internal/ping"
)

// Store is the database side of a batch.
type Store interface {
	WriteBatch(ctx context.Context, batch []StoredPing) (WriteResult, error)
	PublishOutbox(ctx context.Context, publish func(context.Context, []AlertRow) error) (int, error)
}

// LiveCache is the Redis side of a batch.
type LiveCache interface {
	UpdatePositions(ctx context.Context, pings []ping.Ping) (int, error)
	PublishAlerts(ctx context.Context, alerts []AlertRow) error
}

// Producer sends dead letters.
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// Processor handles one polled batch. The caller commits offsets only after Process returns nil.
type Processor struct {
	Store          Store
	Live           LiveCache
	DLQ            Producer
	DLQTopic       string
	Log            *slog.Logger
	RetryLimit     time.Duration // after this long, give up and exit without committing
	AttemptTimeout time.Duration
	Stats          *Stats
	// CrashAfterStore, when set, runs right after the database commit: fault injection for tests.
	CrashAfterStore func()
}

// DeadLetter is a record that can never be processed, and why.
type DeadLetter struct {
	Record *kgo.Record
	Err    error
}

// Route splits records into valid pings and poison records. Validation uses the record's broker
// timestamp, not the local clock, so a replay gives the same answer as the first pass.
func Route(records []*kgo.Record) ([]StoredPing, []DeadLetter) {
	good := make([]StoredPing, 0, len(records))
	var bad []DeadLetter
	for _, r := range records {
		p, err := ping.Decode(r.Value)
		if err == nil {
			err = p.ValidateAt(r.Timestamp)
		}
		if err == nil && string(r.Key) != p.VehicleID {
			// The ping may be on the wrong partition, outside its vehicle's order.
			err = fmt.Errorf("record key %q does not match vehicle_id %q", r.Key, p.VehicleID)
		}
		if err != nil {
			bad = append(bad, DeadLetter{Record: r, Err: err})
			continue
		}
		good = append(good, StoredPing{Ping: p, Partition: r.Partition, Offset: r.Offset})
	}
	return good, bad
}

func (pr *Processor) deadLetterRecord(d DeadLetter) *kgo.Record {
	return &kgo.Record{
		Topic: pr.DLQTopic,
		Key:   d.Record.Key,
		Value: d.Record.Value,
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(d.Err.Error())},
			{Key: "source_topic", Value: []byte(d.Record.Topic)},
			{Key: "source_partition", Value: []byte(strconv.Itoa(int(d.Record.Partition)))},
			{Key: "source_offset", Value: []byte(strconv.FormatInt(d.Record.Offset, 10))},
		},
	}
}

// Process retries the same batch with backoff until every stage succeeds; skipping a failed batch
// would lose it. It returns an error after RetryLimit, or when abort is cancelled.
func (pr *Processor) Process(abort context.Context, records []*kgo.Record) error {
	start := time.Now()
	good, bad := Route(records)
	batchDuration.WithLabelValues("decode").Observe(time.Since(start).Seconds())
	batchSize.Observe(float64(len(records)))

	b := batch{good: good, bad: bad}
	backoff := 200 * time.Millisecond
	for attempt := 1; ; attempt++ {
		err := pr.attempt(&b)
		if err == nil {
			pr.Stats.add(len(b.result.Inserted), len(good)-len(b.result.Inserted), len(bad), len(b.result.Alerts))
			return nil
		}
		if time.Since(start) > pr.RetryLimit {
			return fmt.Errorf("batch failed for %s (%d attempts), last error: %w", pr.RetryLimit, attempt, err)
		}
		pr.Log.Warn("batch failed, retrying the same batch", "attempt", attempt, "backoff", backoff, "err", err)
		select {
		case <-abort.Done():
			return fmt.Errorf("shutdown during retries: %w", err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

// batch is one poll's work and which stages have already succeeded.
type batch struct {
	good            []StoredPing
	bad             []DeadLetter
	dlqDone, dbDone bool
	result          WriteResult
}

// attempt runs each stage not yet done. Every stage is idempotent, so a replay after a crash is safe.
func (pr *Processor) attempt(b *batch) error {
	// A fresh context: shutdown must stop retries, not cut an attempt in half.
	ctx, cancel := context.WithTimeout(context.Background(), pr.AttemptTimeout)
	defer cancel()

	if !b.dlqDone && len(b.bad) > 0 {
		if err := pr.deadLetter(ctx, b.bad); err != nil {
			return err
		}
		b.dlqDone = true
	}
	if !b.dbDone && len(b.good) > 0 {
		res, err := pr.store(ctx, b.good)
		if err != nil {
			return err
		}
		b.result, b.dbDone = res, true
		if pr.CrashAfterStore != nil {
			pr.CrashAfterStore()
		}
	}
	// Redis for every ping, not only new ones: a replay after a crash finds nothing new in the
	// database, but Redis may still be behind.
	if len(b.good) > 0 {
		if err := pr.updatePositions(ctx, b.good); err != nil {
			return err
		}
	}
	return timed("outbox", func() error {
		_, err := pr.Store.PublishOutbox(ctx, pr.Live.PublishAlerts)
		return err
	})
}

func (pr *Processor) deadLetter(ctx context.Context, bad []DeadLetter) error {
	recs := make([]*kgo.Record, len(bad))
	for i, d := range bad {
		recs[i] = pr.deadLetterRecord(d)
		pr.Log.Warn("dead-lettering record", "partition", d.Record.Partition, "offset", d.Record.Offset, "err", d.Err)
	}
	if err := pr.DLQ.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		errorsTotal.WithLabelValues("dlq").Inc()
		return fmt.Errorf("dead-letter produce: %w", err)
	}
	recordsTotal.WithLabelValues("dlq").Add(float64(len(bad)))
	return nil
}

func (pr *Processor) store(ctx context.Context, good []StoredPing) (WriteResult, error) {
	var res WriteResult
	err := timed("db", func() (err error) {
		res, err = pr.Store.WriteBatch(ctx, good)
		return err
	})
	if err != nil {
		return res, err
	}
	committed := time.Now()
	for _, p := range res.Inserted {
		pingToStore.Observe(committed.Sub(p.RecordedAt).Seconds())
	}
	for _, a := range res.Alerts {
		alertsTotal.WithLabelValues(a.Kind).Inc()
	}
	tripsClosedTotal.WithLabelValues("stop").Add(float64(res.TripsClosed))
	recordsTotal.WithLabelValues("inserted").Add(float64(len(res.Inserted)))
	recordsTotal.WithLabelValues("duplicate").Add(float64(len(good) - len(res.Inserted)))
	latePings.Add(float64(res.Late))
	return res, nil
}

func (pr *Processor) updatePositions(ctx context.Context, good []StoredPing) error {
	pings := make([]ping.Ping, len(good))
	for i, sp := range good {
		pings[i] = sp.Ping
	}
	// Any Redis error fails the attempt, so offsets aren't committed (the noeviction contract).
	return timed("redis", func() error {
		_, err := pr.Live.UpdatePositions(ctx, pings)
		return err
	})
}

// timed runs a batch stage, recording its duration on success and counting its errors.
func timed(stage string, fn func() error) error {
	start := time.Now()
	if err := fn(); err != nil {
		errorsTotal.WithLabelValues(stage).Inc()
		return fmt.Errorf("%s: %w", stage, err)
	}
	batchDuration.WithLabelValues(stage).Observe(time.Since(start).Seconds())
	return nil
}

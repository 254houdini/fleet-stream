package consumer

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Consume runs poll -> process -> commit until ctx ends (nil) or a batch fails for good (an error,
// with nothing past the last successful batch committed). The client must use DisableAutoCommit and
// BlockRebalanceOnPoll.
func Consume(ctx context.Context, log *slog.Logger, client *kgo.Client, proc *Processor, pollMax int) error {
	for {
		fetches := client.PollRecords(ctx, pollMax)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) {
				errorsTotal.WithLabelValues("fetch").Inc()
				log.Warn("fetch error", "topic", topic, "partition", partition, "err", err)
			}
		})

		if records := fetches.Records(); len(records) > 0 {
			if err := proc.Process(ctx, records); err != nil {
				return err // exit without committing or releasing the half-processed poll
			}
			commit(log, client, records)
		}
		client.AllowRebalance()
		proc.Stats.MaybeLog(log, 5*time.Second)
	}
}

// commit commits offsets. A failure is safe: the records are replayed and deduplicated.
func commit(log *slog.Logger, client *kgo.Client, records []*kgo.Record) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.CommitRecords(ctx, records...); err != nil {
		errorsTotal.WithLabelValues("commit").Inc()
		log.Warn("offset commit failed; the batch will be replayed and deduplicated", "err", err)
	}
	batchDuration.WithLabelValues("commit").Observe(time.Since(start).Seconds())
}

// RunSweeper closes idle trips once a minute until ctx ends. Every consumer runs it; an advisory lock
// lets one sweep at a time.
func RunSweeper(ctx context.Context, log *slog.Logger, store *PGStore, idle time.Duration) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		sweepCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		n, err := store.SweepIdleTrips(sweepCtx, time.Now().Add(-idle))
		cancel()
		if err != nil {
			errorsTotal.WithLabelValues("sweeper").Inc()
			log.Warn("trip sweeper failed", "err", err)
			continue
		}
		if n > 0 {
			tripsClosedTotal.WithLabelValues("sweeper").Add(float64(n))
			log.Info("sweeper closed idle trips", "trips", n)
		}
	}
}

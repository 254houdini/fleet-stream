package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Jason-Omondi/fleet-stream/internal/ping"
)

var recordTime = time.Date(2026, 11, 28, 9, 0, 0, 0, time.UTC)

func pingRecord(t *testing.T, vehicle string, offset int64) *kgo.Record {
	t.Helper()
	p := ping.Ping{V: 1, EventID: uuid.Must(uuid.NewV7()), VehicleID: vehicle,
		RecordedAt: recordTime.Add(-time.Second), Lat: -1.28, Lon: 36.82}
	v, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: "gps.pings", Key: []byte(vehicle), Value: v, Partition: 3, Offset: offset, Timestamp: recordTime}
}

type fakeStore struct {
	calls   [][]StoredPing
	failFor int // fail this many calls, then succeed
	outbox  int
}

func (f *fakeStore) WriteBatch(_ context.Context, b []StoredPing) (WriteResult, error) {
	f.calls = append(f.calls, b)
	if len(f.calls) <= f.failFor {
		return WriteResult{}, errors.New("database is down")
	}
	res := WriteResult{}
	for _, sp := range b {
		res.Inserted = append(res.Inserted, sp.Ping)
	}
	return res, nil
}

func (f *fakeStore) PublishOutbox(ctx context.Context, publish func(context.Context, []AlertRow) error) (int, error) {
	f.outbox++
	return 0, publish(ctx, nil)
}

type fakeLive struct {
	updates [][]ping.Ping
	fail    error
}

func (f *fakeLive) UpdatePositions(_ context.Context, p []ping.Ping) (int, error) {
	f.updates = append(f.updates, p)
	return len(p), f.fail
}
func (f *fakeLive) PublishAlerts(context.Context, []AlertRow) error { return nil }

type fakeDLQ struct{ records []*kgo.Record }

func (f *fakeDLQ) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.records = append(f.records, rs...)
	out := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		out[i] = kgo.ProduceResult{Record: r}
	}
	return out
}

func newProcessor(s Store, l LiveCache, d Producer) *Processor {
	return &Processor{Store: s, Live: l, DLQ: d, DLQTopic: "gps.pings.dlq",
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), RetryLimit: 5 * time.Second,
		AttemptTimeout: time.Second, Stats: &Stats{}}
}

func TestRoute(t *testing.T) {
	good := pingRecord(t, "veh-0001", 1)
	wrongKey := pingRecord(t, "veh-0002", 2)
	wrongKey.Key = []byte("veh-9999")
	future := pingRecord(t, "veh-0003", 3)
	future.Timestamp = recordTime.Add(-time.Hour) // the ping is 1 h newer than when the broker got it
	junk := &kgo.Record{Key: []byte("junk"), Value: []byte("not json"), Timestamp: recordTime}
	// A ping that was valid when produced stays valid on replay, however late.
	old := pingRecord(t, "veh-0004", 4)

	ok, bad := Route([]*kgo.Record{good, wrongKey, future, junk, old})
	if len(ok) != 2 || ok[0].VehicleID != "veh-0001" || ok[0].Partition != 3 || ok[0].Offset != 1 || ok[1].VehicleID != "veh-0004" {
		t.Errorf("good = %+v", ok)
	}
	wantErrs := []string{"does not match", "in the future", "decode ping"}
	if len(bad) != len(wantErrs) {
		t.Fatalf("got %d dead letters, want %d", len(bad), len(wantErrs))
	}
	for i, want := range wantErrs {
		if !strings.Contains(bad[i].Err.Error(), want) {
			t.Errorf("dead letter %d: %v, want %q", i, bad[i].Err, want)
		}
	}
}

func TestProcessRoutesGoodToStoreAndBadToDLQ(t *testing.T) {
	store, live, dlq := &fakeStore{}, &fakeLive{}, &fakeDLQ{}
	junk := &kgo.Record{Topic: "gps.pings", Key: []byte("junk"), Value: []byte("not json"), Partition: 7, Offset: 42, Timestamp: recordTime}
	records := []*kgo.Record{pingRecord(t, "veh-0001", 1), junk, pingRecord(t, "veh-0002", 2)}

	if err := newProcessor(store, live, dlq).Process(context.Background(), records); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 1 || len(store.calls[0]) != 2 {
		t.Errorf("store calls = %d, want 1 call with 2 pings", len(store.calls))
	}
	if len(live.updates) != 1 || len(live.updates[0]) != 2 {
		t.Errorf("redis updates = %+v", live.updates)
	}
	if store.outbox != 1 {
		t.Errorf("outbox passes = %d, want 1", store.outbox)
	}
	if len(dlq.records) != 1 {
		t.Fatalf("dlq got %d records, want 1", len(dlq.records))
	}
	d := dlq.records[0]
	headers := map[string]string{}
	for _, h := range d.Headers {
		headers[h.Key] = string(h.Value)
	}
	if d.Topic != "gps.pings.dlq" || string(d.Value) != "not json" || string(d.Key) != "junk" ||
		headers["source_partition"] != "7" || headers["source_offset"] != "42" || headers["error"] == "" {
		t.Errorf("dead letter = topic %q key %q value %q headers %v", d.Topic, d.Key, d.Value, headers)
	}
}

func TestProcessRetriesTheSameBatch(t *testing.T) {
	store, dlq := &fakeStore{failFor: 2}, &fakeDLQ{}
	junk := &kgo.Record{Value: []byte("x"), Timestamp: recordTime}
	records := []*kgo.Record{pingRecord(t, "veh-0001", 1), pingRecord(t, "veh-0002", 2), junk}

	if err := newProcessor(store, &fakeLive{}, dlq).Process(context.Background(), records); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 3 {
		t.Fatalf("store called %d times, want 3", len(store.calls))
	}
	for i, call := range store.calls {
		if len(call) != 2 || call[0].EventID != store.calls[0][0].EventID || call[1].EventID != store.calls[0][1].EventID {
			t.Errorf("attempt %d stored a different batch", i+1)
		}
	}
	if len(dlq.records) != 1 {
		t.Errorf("dead letter produced %d times, want once across retries", len(dlq.records))
	}
}

func TestProcessGivesUpWithoutSucceeding(t *testing.T) {
	store := &fakeStore{failFor: 1 << 30}
	p := newProcessor(store, &fakeLive{}, &fakeDLQ{})
	p.RetryLimit = 300 * time.Millisecond
	err := p.Process(context.Background(), []*kgo.Record{pingRecord(t, "veh-0001", 1)})
	if err == nil || !strings.Contains(err.Error(), "database is down") {
		t.Errorf("err = %v, want the database error after giving up", err)
	}
}

func TestProcessRedisErrorFailsTheBatch(t *testing.T) {
	p := newProcessor(&fakeStore{}, &fakeLive{fail: errors.New("OOM command not allowed")}, &fakeDLQ{})
	p.RetryLimit = 300 * time.Millisecond
	if err := p.Process(context.Background(), []*kgo.Record{pingRecord(t, "veh-0001", 1)}); err == nil {
		t.Error("a Redis error must fail the batch, so its offsets are not committed")
	}
}

func TestProcessStopsRetryingOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p := newProcessor(&fakeStore{failFor: 1 << 30}, &fakeLive{}, &fakeDLQ{})
	start := time.Now()
	if err := p.Process(ctx, []*kgo.Record{pingRecord(t, "veh-0001", 1)}); err == nil || time.Since(start) > time.Second {
		t.Errorf("err = %v after %v, want a quick shutdown error", err, time.Since(start))
	}
}

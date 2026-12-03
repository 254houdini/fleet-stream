package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Jason-Omondi/fleet-stream/internal/ping"
)

var now = time.Date(2026, 11, 28, 9, 0, 0, 0, time.UTC)

// fakeProducer records what it was asked to produce, and can fail.
type fakeProducer struct {
	records []*kgo.Record
	fail    error
}

func (f *fakeProducer) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	var out kgo.ProduceResults
	for _, r := range rs {
		if f.fail == nil {
			f.records = append(f.records, r)
		}
		out = append(out, kgo.ProduceResult{Record: r, Err: f.fail})
	}
	return out
}

func newHandler(p Producer) *Handler {
	return &Handler{
		Producer: p, Topic: "gps.pings", MaxBatch: 500, MaxBodyBytes: 1 << 20,
		ProduceTimeout: time.Second, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now: func() time.Time { return now },
	}
}

func pingJSON(vehicle string) map[string]any {
	return map[string]any{
		"v": 1, "event_id": uuid.Must(uuid.NewV7()).String(), "vehicle_id": vehicle,
		"recorded_at": now.Add(-time.Second).Format(time.RFC3339Nano), "lat": -1.286389, "lon": 36.817223,
	}
}

func batchBody(t *testing.T, pings ...map[string]any) []byte {
	t.Helper()
	b, err := json.Marshal(pings)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func post(h http.Handler, contentType string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/pings", bytes.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestAcceptedBatchIsProducedKeyedByVehicle(t *testing.T) {
	fp := &fakeProducer{}
	a, b := pingJSON("veh-0001"), pingJSON("veh-0002")
	rec := post(newHandler(fp), "application/json; charset=utf-8", batchBody(t, a, b))

	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d, body %s", rec.Code, rec.Body)
	}
	if strings.TrimSpace(rec.Body.String()) != `{"accepted":2}` {
		t.Errorf("body = %s", rec.Body)
	}
	if len(fp.records) != 2 {
		t.Fatalf("produced %d records, want 2", len(fp.records))
	}
	for i, want := range []map[string]any{a, b} {
		r := fp.records[i]
		if r.Topic != "gps.pings" || string(r.Key) != want["vehicle_id"] {
			t.Errorf("record %d: topic %q key %q", i, r.Topic, r.Key)
		}
		got, err := ping.Decode(r.Value) // the value must be a valid canonical ping
		if err != nil {
			t.Fatalf("record %d value doesn't decode: %v", i, err)
		}
		if got.EventID.String() != want["event_id"] {
			t.Errorf("record %d: event_id %s, want %s (the client's ID must be kept)", i, got.EventID, want["event_id"])
		}
	}
}

func TestRejections(t *testing.T) {
	bad := pingJSON("veh-0002")
	bad["lat"] = 91

	tests := []struct {
		name        string
		contentType string
		body        []byte
		wantCode    int
		wantInBody  string
	}{
		{"not JSON content type", "text/plain", []byte(`[]`), http.StatusUnsupportedMediaType, "application/json"},
		{"no content type", "", []byte(`[]`), http.StatusUnsupportedMediaType, "application/json"},
		{"empty array", "application/json", []byte(`[]`), http.StatusBadRequest, "empty"},
		{"not an array", "application/json", []byte(`{"v":1}`), http.StatusBadRequest, "JSON array"},
		{"malformed JSON", "application/json", []byte(`[{"v":1`), http.StatusBadRequest, "JSON array"},
		{"trailing data", "application/json", append(batchBody(t, pingJSON("veh-0001")), []byte(`[]`)...), http.StatusBadRequest, "after the array"},
		{"invalid ping, with its index", "application/json", batchBody(t, pingJSON("veh-0001"), bad), http.StatusBadRequest, `"index":1`},
		{"body too large", "application/json", bytes.Repeat([]byte(" "), 1<<20+1), http.StatusRequestEntityTooLarge, "larger than"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fp := &fakeProducer{}
			rec := post(newHandler(fp), tt.contentType, tt.body)
			if rec.Code != tt.wantCode || !strings.Contains(rec.Body.String(), tt.wantInBody) {
				t.Errorf("got %d %s, want %d containing %q", rec.Code, rec.Body, tt.wantCode, tt.wantInBody)
			}
			if len(fp.records) != 0 {
				t.Errorf("produced %d records for a rejected request", len(fp.records))
			}
		})
	}
}

func TestInvalidPingResponseListsFieldErrors(t *testing.T) {
	bad := pingJSON("veh-0001")
	bad["lat"], bad["lon"] = 91, 181
	rec := post(newHandler(&fakeProducer{}), "application/json", batchBody(t, bad))

	var resp errorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Pings) != 1 || len(resp.Pings[0].Errors) != 2 || resp.Pings[0].Errors[0].Field != "lat" {
		t.Errorf("response = %+v, want ping 0 with lat and lon errors", resp)
	}
}

func TestOneBadPingRejectsTheWholeBatch(t *testing.T) {
	pings := make([]map[string]any, 500)
	for i := range pings {
		pings[i] = pingJSON(fmt.Sprintf("veh-%04d", i))
	}
	pings[317]["recorded_at"] = now.Add(time.Hour).Format(time.RFC3339) // 1 h in the future

	fp := &fakeProducer{}
	rec := post(newHandler(fp), "application/json", batchBody(t, pings...))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"index":317`) {
		t.Errorf("got %d %s", rec.Code, rec.Body)
	}
	if len(fp.records) != 0 {
		t.Errorf("produced %d records, want none", len(fp.records))
	}
}

func TestBatchOverTheLimit(t *testing.T) {
	h := newHandler(&fakeProducer{})
	h.MaxBatch = 3
	rec := post(h, "application/json", batchBody(t, pingJSON("a"), pingJSON("b"), pingJSON("c"), pingJSON("d")))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "maximum is 3") {
		t.Errorf("got %d %s", rec.Code, rec.Body)
	}
}

func TestProduceFailureIs503WithRetryAfter(t *testing.T) {
	fp := &fakeProducer{fail: errors.New("broker unavailable")}
	rec := post(newHandler(fp), "application/json", batchBody(t, pingJSON("veh-0001")))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Errorf("got %d, Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
}

package mapapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"

	"github.com/Jason-Omondi/fleet-stream/internal/live"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func startHub(t *testing.T, interval time.Duration, buf int) (*Hub, chan *redis.Message) {
	t.Helper()
	h := NewHub(interval, buf, quiet)
	msgs := make(chan *redis.Message)
	stop := make(chan struct{})
	go h.Run(msgs, stop)
	t.Cleanup(func() { close(stop) })
	return h, msgs
}

func position(id string, at time.Time, lat float64) *redis.Message {
	b, _ := json.Marshal(live.Position{ID: id, Lat: lat, Lon: 36.8, RecordedAt: live.FormatTime(at)})
	return &redis.Message{Channel: live.PositionsChannel, Payload: string(b)}
}

func alert(id string) *redis.Message {
	b, _ := json.Marshal(live.Alert{AlertID: id, Kind: "enter"})
	return &redis.Message{Channel: live.AlertsChannel, Payload: string(b)}
}

func recv(t *testing.T, c *client) (frame, bool) {
	t.Helper()
	select {
	case data, ok := <-c.send:
		if !ok {
			return frame{}, false
		}
		var f frame
		if err := json.Unmarshal(data, &f); err != nil {
			t.Fatal(err)
		}
		return f, true
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a frame")
		return frame{}, false
	}
}

func TestSlowClientIsDroppedOthersUnaffected(t *testing.T) {
	h, msgs := startHub(t, 5*time.Millisecond, 4)
	slow, fast := h.Register(), h.Register()

	// One position per frame. The fast client reads each frame before the next position is sent; the
	// slow one never reads.
	t0 := time.Now()
	for i := range 50 {
		msgs <- position("veh-1", t0.Add(time.Duration(i)*time.Millisecond), -1.1)
		select {
		case _, ok := <-fast.send:
			if !ok {
				t.Fatalf("fast client was dropped at frame %d", i)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("frame %d never reached the fast client: the hub blocked on the slow one", i)
		}
	}

	// The slow client has its 4 queued frames, then its channel is closed: it was dropped.
	for range 4 {
		if _, ok := recv(t, slow); !ok {
			t.Fatal("slow client's queue closed before its buffered frames")
		}
	}
	if _, ok := recv(t, slow); ok {
		t.Error("slow client was not dropped")
	}
}

func TestCoalescingKeepsNewestPerVehicle(t *testing.T) {
	h, msgs := startHub(t, 50*time.Millisecond, 16)
	c := h.Register()
	t0 := time.Now().Add(-time.Second)

	msgs <- position("veh-1", t0, -1.1)
	msgs <- position("veh-1", t0.Add(200*time.Millisecond), -1.3) // newest for veh-1
	msgs <- position("veh-1", t0.Add(100*time.Millisecond), -1.2) // arrives late: older, ignored
	msgs <- position("veh-2", t0, -1.5)

	f, ok := recv(t, c)
	if !ok || f.Type != "positions" {
		t.Fatalf("got %+v", f)
	}
	lats := map[string]float64{}
	for _, raw := range f.Vehicles {
		var p live.Position
		json.Unmarshal(raw, &p)
		lats[p.ID] = p.Lat
	}
	if len(f.Vehicles) != 2 || lats["veh-1"] != -1.3 || lats["veh-2"] != -1.5 {
		t.Errorf("frame vehicles = %v, want veh-1 at -1.3 and veh-2 at -1.5", lats)
	}
}

// Found by the failure drills: 60 alerts published in one second got a healthy browser dropped when
// each alert was its own frame. A burst must arrive whole, in order, without filling the client's queue.
func TestAlertBurstIsBatchedNotDropped(t *testing.T) {
	h, msgs := startHub(t, 20*time.Millisecond, 4)
	c := h.Register()
	for i := range 100 {
		msgs <- alert(fmt.Sprint(i))
	}
	var got []string
	for frames := 0; len(got) < 100; frames++ {
		f, ok := recv(t, c)
		if !ok {
			t.Fatalf("client dropped after %d alerts in %d frames", len(got), frames)
		}
		if f.Type != "alerts" {
			t.Fatalf("frame type %q, want alerts", f.Type)
		}
		for _, raw := range f.Alerts {
			var a live.Alert
			json.Unmarshal(raw, &a)
			got = append(got, a.AlertID)
		}
	}
	for i, id := range got {
		if id != fmt.Sprint(i) {
			t.Fatalf("alert %d is %q: alerts out of order or lost", i, id)
		}
	}
}

func TestUnregisterClosesTheQueue(t *testing.T) {
	h, _ := startHub(t, time.Hour, 4)
	c := h.Register()
	h.Unregister(c)
	if _, ok := <-c.send; ok {
		t.Error("queue still open after unregister")
	}
}

func TestWebSocketRejectsOtherOrigins(t *testing.T) {
	h, _ := startHub(t, time.Hour, 4)
	srv := httptest.NewServer((&Server{Hub: h, Log: quiet}).Routes())
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/ws", &websocket.DialOptions{
		HTTPHeader: http.Header{"Origin": []string{"https://evil.example"}},
	})
	if err == nil {
		t.Fatal("connection from another origin was accepted")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %v, want 403", resp)
	}
}

func TestFreshnessValidation(t *testing.T) {
	srv := (&Server{Log: quiet}).Routes()
	tests := []struct {
		body string
		want int
	}{
		{`[0.4, 1.2, 0]`, http.StatusNoContent},
		{`[-1]`, http.StatusBadRequest},
		{`[601]`, http.StatusBadRequest},
		{`["x"]`, http.StatusBadRequest},
		{`{"a":1}`, http.StatusBadRequest},
		{"[" + strings.Repeat("1,", maxFreshnessSamples) + "1]", http.StatusBadRequest},
	}
	for _, tt := range tests {
		req := httptest.NewRequest(http.MethodPost, "/api/freshness", strings.NewReader(tt.body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != tt.want {
			t.Errorf("body %.30q: got %d, want %d", tt.body, rec.Code, tt.want)
		}
	}
}

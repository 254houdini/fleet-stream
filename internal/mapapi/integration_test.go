package mapapi

// Against the running stack and a running mapapi (bin/mapapi.exe). The tests publish their own position
// messages to Redis, so the simulator and consumer don't need to be running:
//
//	FLEET_INTEGRATION=1 go test ./internal/mapapi/ -run Integration -v

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/redis/go-redis/v9"

	"github.com/Jason-Omondi/fleet-stream/internal/env"
	"github.com/Jason-Omondi/fleet-stream/internal/live"
)

const liveURL = "127.0.0.1:8090"

func skipUnlessIntegration(t *testing.T) {
	if os.Getenv("FLEET_INTEGRATION") != "1" {
		t.Skip("set FLEET_INTEGRATION=1 with the stack and mapapi running")
	}
}

// publishPositions publishes a test vehicle's position on the live channel every 100 ms until ctx ends,
// standing in for the consumer so the tests don't depend on the simulator.
func publishPositions(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := env.LoadDotEnv("../../.env"); err != nil {
		t.Fatal(err)
	}
	var cfg env.Reader
	addr := cfg.String("REDIS_ADDR")
	if err := cfg.Err(); err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { rdb.Close() })
	go func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			b, _ := json.Marshal(live.Position{ID: "test-mapapi-integration", Lat: -1.29, Lon: 36.82, RecordedAt: live.FormatTime(time.Now())})
			rdb.Publish(ctx, live.PositionsChannel, b)
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
}

func dialLive(t *testing.T, ctx context.Context) *websocket.Conn {
	t.Helper()
	c, _, err := websocket.Dial(ctx, "ws://"+liveURL+"/ws", &websocket.DialOptions{
		HTTPHeader: http.Header{"Origin": []string{"http://" + liveURL}},
	})
	if err != nil {
		t.Fatal(err)
	}
	c.SetReadLimit(8 << 20)
	return c
}

func TestIntegrationSnapshotThenStream(t *testing.T) {
	skipUnlessIntegration(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := dialLive(t, ctx)
	defer c.CloseNow()
	publishPositions(t, ctx)

	var types []string
	positions := 0
	for positions < 3 {
		_, data, err := c.Read(ctx)
		if err != nil {
			t.Fatalf("after %v: %v", types, err)
		}
		var f struct {
			Type     string            `json:"type"`
			Vehicles []json.RawMessage `json:"vehicles"`
		}
		if err := json.Unmarshal(data, &f); err != nil {
			t.Fatal(err)
		}
		types = append(types, f.Type)
		if f.Type == "positions" {
			positions++
		}
	}
	if types[0] != "snapshot" {
		t.Errorf("first frame = %q, want snapshot", types[0])
	}
	c.Close(websocket.StatusNormalClosure, "")
}

func goroutines(t *testing.T) int {
	t.Helper()
	resp, err := http.Get("http://" + liveURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "mapapi_goroutines "); ok {
			n, _ := strconv.ParseFloat(v, 64)
			return int(n)
		}
	}
	t.Fatal("mapapi_goroutines not found")
	return 0
}

func TestIntegrationNoGoroutineLeak(t *testing.T) {
	skipUnlessIntegration(t)
	before := goroutines(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for range 100 {
		c := dialLive(t, ctx)
		if _, _, err := c.Read(ctx); err != nil { // the snapshot
			t.Fatal(err)
		}
		c.Close(websocket.StatusNormalClosure, "")
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		after := goroutines(t)
		if after <= before+5 {
			t.Logf("goroutines: %d before, %d after 100 connections", before, after)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutines: %d before, %d after 100 connections: a leak", before, after)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

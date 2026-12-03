package consumer

// Integration tests against the real stack (docker compose up). Skipped unless FLEET_INTEGRATION=1:
//
//	FLEET_INTEGRATION=1 go test ./internal/consumer/ -run Integration -v

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/Jason-Omondi/fleet-stream/internal/connect"
	"github.com/Jason-Omondi/fleet-stream/internal/env"
	"github.com/Jason-Omondi/fleet-stream/internal/geofence"
	"github.com/Jason-Omondi/fleet-stream/internal/live"
	"github.com/Jason-Omondi/fleet-stream/internal/ping"
	"github.com/Jason-Omondi/fleet-stream/internal/vstate"
)

type stack struct {
	pool   *pgxpool.Pool
	rdb    *redis.Client
	fences *geofence.Set
	store  *PGStore
}

func integration(t *testing.T) *stack {
	t.Helper()
	if os.Getenv("FLEET_INTEGRATION") != "1" {
		t.Skip("set FLEET_INTEGRATION=1 to run against the docker compose stack")
	}
	if err := env.LoadDotEnv("../../.env"); err != nil {
		t.Fatal(err)
	}
	var cfg env.Reader
	pgURL, redisAddr := cfg.PostgresURL(), cfg.String("REDIS_ADDR")
	if err := cfg.Err(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	pool, err := connect.Postgres(ctx, pgURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	rdb, err := connect.Redis(ctx, redisAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rdb.Close() })
	fences, err := geofence.Load("../../deploy/geofences.geojson")
	if err != nil {
		t.Fatal(err)
	}
	return &stack{pool: pool, rdb: rdb, fences: fences, store: &PGStore{Pool: pool, Fences: fences, Trips: vstate.DefaultConfig}}
}

// vehicle returns an unused vehicle ID whose rows and Redis entries are removed after the test.
func (s *stack) vehicle(t *testing.T) string {
	id := "it-" + uuid.NewString()[:13]
	t.Cleanup(func() {
		ctx := context.Background()
		for _, table := range []string{"pings", "geofence_alerts", "trips", "vehicle_state"} {
			if _, err := s.pool.Exec(ctx, "DELETE FROM "+table+" WHERE vehicle_id = $1", id); err != nil {
				t.Errorf("cleanup %s: %v", table, err)
			}
		}
		s.rdb.HDel(ctx, live.PositionsHash, id)
		s.rdb.HDel(ctx, live.TimestampsHash, id)
	})
	return id
}

func count(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// crossingCBD returns pings that drive east into the CBD fence and out again, 10 s apart (~32 km/h).
func crossingCBD(vehicle string, start time.Time) []StoredPing {
	const lat = -1.2850
	var out []StoredPing
	for i := range 40 {
		lon := 36.8100 + float64(i)*0.0008 // ~89 m per ping: outside, inside (36.814-36.832), outside
		s := 32.0
		out = append(out, StoredPing{Ping: ping.Ping{V: 1, EventID: uuid.Must(uuid.NewV7()), VehicleID: vehicle,
			RecordedAt: start.Add(time.Duration(i) * 10 * time.Second).Truncate(time.Microsecond).UTC(),
			Lat:        lat, Lon: lon, SpeedKPH: &s}, Partition: 0, Offset: int64(i)})
	}
	return out
}

func TestIntegrationReplayIsIdempotent(t *testing.T) {
	st := integration(t)
	ctx := context.Background()
	vehicle := st.vehicle(t)
	batch := crossingCBD(vehicle, time.Now().Add(-10*time.Minute))

	first, err := st.store.WriteBatch(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Inserted) != len(batch) {
		t.Errorf("first pass inserted %d, want %d", len(first.Inserted), len(batch))
	}
	kinds := map[string]int{}
	for _, a := range first.Alerts {
		kinds[a.GeofenceID+":"+a.Kind]++
	}
	if kinds["cbd:enter"] != 1 || kinds["cbd:exit"] != 1 {
		t.Errorf("alerts = %v, want one cbd enter and one cbd exit", kinds)
	}

	second, err := st.store.WriteBatch(ctx, batch) // the replay after a crash
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Inserted) != 0 || len(second.Alerts) != 0 {
		t.Errorf("replay inserted %d pings and %d alerts, want 0 and 0", len(second.Inserted), len(second.Alerts))
	}
	if n := count(t, st.pool, `SELECT count(*) FROM pings WHERE vehicle_id = $1`, vehicle); n != len(batch) {
		t.Errorf("pings rows = %d, want %d", n, len(batch))
	}
	if n := count(t, st.pool, `SELECT count(*) FROM geofence_alerts WHERE vehicle_id = $1`, vehicle); n != 2 {
		t.Errorf("alert rows = %d, want 2", n)
	}
	// 40 moving pings over ~3.5 km: one open trip.
	if n := count(t, st.pool, `SELECT count(*) FROM trips WHERE vehicle_id = $1 AND ended_at IS NULL`, vehicle); n != 1 {
		t.Errorf("open trips = %d, want 1", n)
	}

	// The outbox publishes the two alerts exactly once (per pass), then has nothing left.
	var published []AlertRow
	if _, err := st.store.PublishOutbox(ctx, func(_ context.Context, a []AlertRow) error {
		for _, x := range a {
			if x.VehicleID == vehicle {
				published = append(published, x)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(published) != 2 {
		t.Errorf("published %d alerts for this vehicle, want 2", len(published))
	}
	if n := count(t, st.pool, `SELECT count(*) FROM geofence_alerts WHERE vehicle_id = $1 AND published_at IS NULL`, vehicle); n != 0 {
		t.Errorf("%d alerts still unpublished", n)
	}
}

func TestIntegrationSweeperClosesIdleTrips(t *testing.T) {
	st := integration(t)
	ctx := context.Background()
	vehicle := st.vehicle(t)
	if _, err := st.store.WriteBatch(ctx, crossingCBD(vehicle, time.Now().Add(-30*time.Minute))); err != nil {
		t.Fatal(err)
	}
	// Retry until this run holds the advisory lock (a running consumer may be sweeping).
	deadline := time.Now().Add(10 * time.Second)
	for count(t, st.pool, `SELECT count(*) FROM trips WHERE vehicle_id = $1 AND ended_at IS NULL`, vehicle) > 0 {
		if time.Now().After(deadline) {
			t.Fatal("sweeper did not close the idle trip")
		}
		if _, err := st.store.SweepIdleTrips(ctx, time.Now().Add(-10*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(t, st.pool, `SELECT count(*) FROM vehicle_state WHERE vehicle_id = $1 AND trip_id IS NULL`, vehicle); n != 1 {
		t.Errorf("vehicle_state still has an open trip")
	}
}

func TestIntegrationRedisNewerOnly(t *testing.T) {
	st := integration(t)
	ctx := context.Background()
	l, err := NewLive(ctx, st.rdb, st.fences)
	if err != nil {
		t.Fatal(err)
	}
	vehicle := st.vehicle(t)
	at := time.Now().Truncate(time.Microsecond)
	mk := func(at time.Time, lat float64) ping.Ping {
		return ping.Ping{V: 1, EventID: uuid.Must(uuid.NewV7()), VehicleID: vehicle, RecordedAt: at, Lat: lat, Lon: 36.8}
	}
	steps := []struct {
		name    string
		p       ping.Ping
		updated int
		wantLat float64
	}{
		{"first", mk(at, -1.1), 1, -1.1},
		{"older", mk(at.Add(-time.Second), -1.2), 0, -1.1},
		{"equal", mk(at, -1.3), 0, -1.1},
		{"newer", mk(at.Add(time.Microsecond), -1.4), 1, -1.4},
	}
	for _, s := range steps {
		n, err := l.UpdatePositions(ctx, []ping.Ping{s.p})
		if err != nil {
			t.Fatalf("%s: %v", s.name, err)
		}
		got, err := st.rdb.HGet(ctx, live.PositionsHash, vehicle).Result()
		if err != nil {
			t.Fatal(err)
		}
		if n != s.updated || !containsLat(got, s.wantLat) {
			t.Errorf("%s: updated=%d stored=%s, want updated=%d lat %v", s.name, n, got, s.updated, s.wantLat)
		}
	}

	// Redis forgets its scripts on restart; SCRIPT FLUSH simulates that. The update must still work.
	if err := st.rdb.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if n, err := l.UpdatePositions(ctx, []ping.Ping{mk(at.Add(time.Second), -1.5)}); err != nil || n != 1 {
		t.Errorf("after SCRIPT FLUSH: n=%d err=%v, want NOSCRIPT handled", n, err)
	}
}

func containsLat(js string, lat float64) bool {
	return strings.Contains(js, fmt.Sprintf(`"lat":%v`, lat))
}

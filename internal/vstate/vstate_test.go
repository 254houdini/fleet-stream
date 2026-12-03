package vstate

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Jason-Omondi/fleet-stream/internal/ping"
)

var t0 = time.Date(2026, 11, 28, 8, 0, 0, 0, time.UTC)

// fencesFunc adapts a function to the Fences interface.
type fencesFunc func(lat, lon float64) []string

func (f fencesFunc) Containing(lat, lon float64) []string { return f(lat, lon) }

// Fences for transition tests: "a" covers lat > 0, "b" covers lat > 1 (so lat 2 is inside both).
var testFences = fencesFunc(func(lat, lon float64) []string {
	var ids []string
	if lat > 0 {
		ids = append(ids, "a")
	}
	if lat > 1 {
		ids = append(ids, "b")
	}
	return ids
})

var noFences = fencesFunc(func(lat, lon float64) []string { return nil })

func speed(v float64) *float64 { return &v }

func mkPing(at time.Time, lat, lon float64, kph *float64) ping.Ping {
	return ping.Ping{
		V: 1, EventID: uuid.Must(uuid.NewV7()), VehicleID: "veh-0001",
		RecordedAt: at, Lat: lat, Lon: lon, SpeedKPH: kph,
	}
}

// drive returns pings 1 s apart for `seconds`, starting at `start`, moving east at kph from lon.
func drive(start time.Time, seconds int, lon, kph float64) ([]ping.Ping, float64) {
	const lat = -1.29
	degPerSec := (kph / 3.6) / (111320 * math.Cos(lat*math.Pi/180))
	var out []ping.Ping
	for i := range seconds {
		out = append(out, mkPing(start.Add(time.Duration(i)*time.Second), lat, lon, speed(kph)))
		lon += degPerSec
	}
	return out, lon
}

// park returns stopped pings 10 s apart covering `d`, with optional speed jitter.
func park(start time.Time, d time.Duration, lon, kph float64) []ping.Ping {
	var out []ping.Ping
	for at := start; at.Before(start.Add(d)); at = at.Add(10 * time.Second) {
		out = append(out, mkPing(at, -1.29, lon, speed(kph)))
	}
	return out
}

func kinds(alerts []Alert) []string {
	var out []string
	for _, a := range alerts {
		out = append(out, a.Kind+":"+a.GeofenceID)
	}
	return out
}

func TestFenceTransitions(t *testing.T) {
	tests := []struct {
		name   string
		before []string // InsideFences before; nil with known=false means a new vehicle
		known  bool
		lat    float64
		want   []string
	}{
		{"outside to inside", nil, true, 0.5, []string{"enter:a"}},
		{"inside to inside", []string{"a"}, true, 0.5, nil},
		{"inside to outside", []string{"a"}, true, -0.5, []string{"exit:a"}},
		{"outside to two fences at once", nil, true, 2, []string{"enter:a", "enter:b"}},
		{"two fences to one", []string{"a", "b"}, true, 0.5, []string{"exit:b"}},
		{"new vehicle, first ping inside", nil, false, 0.5, []string{"enter:a"}},
		{"outside to outside", nil, true, -3, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := &State{VehicleID: "veh-0001", Known: tt.known, InsideFences: tt.before}
			if tt.known {
				st.LastRecordedAt = t0
			}
			res := Apply(DefaultConfig, testFences, st, []ping.Ping{mkPing(t0.Add(time.Second), tt.lat, 0, speed(0))})
			if got := kinds(res.Alerts); !slices.Equal(got, tt.want) {
				t.Errorf("alerts = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestLatePingChangesNothing(t *testing.T) {
	st := &State{VehicleID: "veh-0001", Known: true, LastRecordedAt: t0, LastLat: -0.5, InsideFences: nil}
	for _, at := range []time.Time{t0.Add(-time.Minute), t0} { // older, and exactly equal
		res := Apply(DefaultConfig, testFences, st, []ping.Ping{mkPing(at, 0.5, 0, speed(50))})
		if len(res.Alerts) != 0 || res.Changed || res.Late != 1 || st.Trip != nil {
			t.Errorf("late ping at %v: alerts=%v changed=%v late=%d trip=%v", at, res.Alerts, res.Changed, res.Late, st.Trip)
		}
	}
	if !st.LastRecordedAt.Equal(t0) || st.LastLat != -0.5 {
		t.Errorf("state moved backwards: %+v", st)
	}
}

func TestReplayOfSamePingsIsANoOp(t *testing.T) {
	pings := []ping.Ping{mkPing(t0, -0.5, 0, speed(0)), mkPing(t0.Add(time.Second), 0.5, 0, speed(0))}
	st := &State{VehicleID: "veh-0001"}
	first := Apply(DefaultConfig, testFences, st, pings)
	second := Apply(DefaultConfig, testFences, st, pings)
	if len(first.Alerts) != 1 || len(second.Alerts) != 0 || second.Changed {
		t.Errorf("first=%v second=%v changed=%v", kinds(first.Alerts), kinds(second.Alerts), second.Changed)
	}
}

func TestPingsAreAppliedInRecordedAtOrder(t *testing.T) {
	// Out of order in the batch: inside (t+2), outside (t+1). In time order that's outside then inside.
	st := &State{VehicleID: "veh-0001", Known: true, LastRecordedAt: t0, InsideFences: []string{"a"}}
	in := mkPing(t0.Add(2*time.Second), 0.5, 0, speed(0))
	out := mkPing(t0.Add(time.Second), -0.5, 0, speed(0))
	res := Apply(DefaultConfig, testFences, st, []ping.Ping{in, out})
	if got := kinds(res.Alerts); !slices.Equal(got, []string{"exit:a", "enter:a"}) {
		t.Errorf("alerts = %v, want exit then enter", got)
	}
}

func TestAlertIDIsDeterministic(t *testing.T) {
	ev := uuid.MustParse("01a22170-2fcb-7abc-8123-456789abcdef")
	if AlertID(ev, "cbd", "enter") != AlertID(ev, "cbd", "enter") {
		t.Error("same inputs gave different IDs")
	}
	if AlertID(ev, "cbd", "enter") == AlertID(ev, "cbd", "exit") || AlertID(ev, "cbd", "enter") == AlertID(ev, "jkia", "enter") {
		t.Error("different inputs gave the same ID")
	}
}

// runTrips applies pings one batch at a time (as the consumer would) and collects every trip change.
func runTrips(t *testing.T, batches ...[]ping.Ping) ([]TripChange, *State) {
	t.Helper()
	st := &State{VehicleID: "veh-0001"}
	var all []TripChange
	for _, b := range batches {
		all = append(all, Apply(DefaultConfig, noFences, st, b).Trips...)
	}
	return all, st
}

// lastByID keeps the final version of each trip, as the trips table would after the upserts.
func lastByID(changes []TripChange) map[uuid.UUID]TripChange {
	m := map[uuid.UUID]TripChange{}
	for _, c := range changes {
		m[c.Trip.ID] = c
	}
	return m
}

func TestTrips(t *testing.T) {
	t.Run("move, stop 1 min, move is one trip", func(t *testing.T) {
		d1, lon := drive(t0, 60, 36.8, 36)
		stop := park(t0.Add(60*time.Second), time.Minute, lon, 0)
		d2, _ := drive(t0.Add(2*time.Minute), 60, lon, 36)
		changes, st := runTrips(t, d1, stop, d2)
		trips := lastByID(changes)
		if len(trips) != 1 || st.Trip == nil {
			t.Fatalf("got %d trips (open: %v), want 1 open trip", len(trips), st.Trip != nil)
		}
		if tr := trips[d1[0].EventID]; tr.Trip.PingCount != 120 || !tr.EndedAt.IsZero() {
			t.Errorf("trip = %+v, want 120 moving pings and still open", tr)
		}
	})

	t.Run("move, stop 4 min, move is two trips", func(t *testing.T) {
		d1, lon := drive(t0, 60, 36.8, 36)
		stop := park(t0.Add(60*time.Second), 4*time.Minute, lon, 0)
		d2, _ := drive(t0.Add(5*time.Minute), 60, lon, 36)
		changes, _ := runTrips(t, d1, stop, d2)
		trips := lastByID(changes)
		if len(trips) != 2 {
			t.Fatalf("got %d trips, want 2", len(trips))
		}
		first, second := trips[d1[0].EventID], trips[d2[0].EventID]
		if !first.EndedAt.Equal(d1[59].RecordedAt) {
			t.Errorf("first trip ended at %v, want the last moving ping %v", first.EndedAt, d1[59].RecordedAt)
		}
		if !second.EndedAt.IsZero() {
			t.Errorf("second trip should still be open, ended at %v", second.EndedAt)
		}
		// 59 segments of 10 m at 36 km/h, 1 s apart.
		if math.Abs(first.Trip.DistanceM-590) > 2 {
			t.Errorf("first trip distance = %.1f m, want ~590", first.Trip.DistanceM)
		}
		if first.Trip.MaxSpeedKPH != 36 {
			t.Errorf("max speed = %v", first.Trip.MaxSpeedKPH)
		}
	})

	t.Run("GPS jitter of 3 km/h while parked is not a trip", func(t *testing.T) {
		changes, st := runTrips(t, park(t0, 30*time.Minute, 36.8, 3))
		if len(changes) != 0 || st.Trip != nil {
			t.Errorf("got %d trip changes, open=%v; want none", len(changes), st.Trip != nil)
		}
	})

	t.Run("a trip under 100 m is discarded", func(t *testing.T) {
		d, lon := drive(t0, 5, 36.8, 36) // ~40 m
		stop := park(t0.Add(5*time.Second), 5*time.Minute, lon, 0)
		changes, st := runTrips(t, d, stop)
		if len(changes) != 0 || st.Trip != nil {
			t.Errorf("got %d trip changes, want none", len(changes))
		}
	})

	t.Run("silence longer than the stop threshold ends the trip", func(t *testing.T) {
		d1, lon := drive(t0, 60, 36.8, 36)
		d2, _ := drive(t0.Add(10*time.Minute), 60, lon+0.01, 36) // no pings for ~9 min
		trips := lastByID(func() []TripChange { c, _ := runTrips(t, d1, d2); return c }())
		if len(trips) != 2 || trips[d1[0].EventID].EndedAt.IsZero() {
			t.Errorf("want the first trip closed and a second one open, got %+v", trips)
		}
	})

	t.Run("a trip spanning batches is upserted once per batch", func(t *testing.T) {
		d, _ := drive(t0, 90, 36.8, 36)
		changes, _ := runTrips(t, d[:30], d[30:60], d[60:])
		if len(changes) != 3 || changes[2].Trip.PingCount != 90 {
			t.Errorf("got %d changes (last count %d), want 3 upserts ending at 90 pings", len(changes), changes[len(changes)-1].Trip.PingCount)
		}
	})
}

func TestCloseIdle(t *testing.T) {
	d, _ := drive(t0, 60, 36.8, 36)
	_, st := runTrips(t, d)
	change := CloseIdle(DefaultConfig, st)
	if change == nil || !change.EndedAt.Equal(d[59].RecordedAt) || st.Trip != nil {
		t.Fatalf("CloseIdle = %+v, open trip after = %v", change, st.Trip)
	}
	if CloseIdle(DefaultConfig, st) != nil {
		t.Error("closing again should do nothing")
	}
}

func TestSpeedDerivedWhenMissing(t *testing.T) {
	// 100 m in 10 s = 36 km/h, with no speed reported: moving.
	st := &State{VehicleID: "veh-0001", Known: true, LastRecordedAt: t0, LastLat: -1.29, LastLon: 36.8}
	degPer100m := 100 / (111320 * math.Cos(-1.29*math.Pi/180))
	Apply(DefaultConfig, noFences, st, []ping.Ping{mkPing(t0.Add(10*time.Second), -1.29, 36.8+degPer100m, nil)})
	if st.Trip == nil || math.Abs(st.Trip.MaxSpeedKPH-36) > 0.5 {
		t.Errorf("trip = %+v, want a trip at ~36 km/h", st.Trip)
	}
}

func TestHaversine(t *testing.T) {
	// One degree of latitude is ~111.2 km.
	if d := HaversineM(0, 36.8, 1, 36.8); math.Abs(d-111195) > 100 {
		t.Errorf("1 degree = %.0f m", d)
	}
	if d := HaversineM(-1.29, 36.8, -1.29, 36.8); d != 0 {
		t.Errorf("same point = %v", d)
	}
}

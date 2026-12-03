// Package vstate is the pure per-vehicle state machine behind geofence alerts and trips (ADR-0004,
// ADR-0005). Pings apply in recorded_at order; one not newer than the state is skipped, so state never
// moves backwards.
package vstate

import (
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Jason-Omondi/fleet-stream/internal/ping"
)

// alertNamespace makes alert IDs deterministic, so a replay can't duplicate an alert. Never change it.
var alertNamespace = uuid.MustParse("6f1c2a8e-5b0d-4c3e-9a77-0d2b1e4f9c11")

// Config holds the trip rules (ADR-0005).
type Config struct {
	// MovingKPH: a ping faster than this is "moving".
	MovingKPH float64
	// StopAfter: a trip ends at the last moving ping before a stop (or silence) at least this long.
	StopAfter time.Duration
	// MinDistanceM and MinPings: shorter trips are discarded (never written).
	MinDistanceM float64
	MinPings     int
}

// DefaultConfig is the configuration in ADR-0005.
var DefaultConfig = Config{MovingKPH: 5, StopAfter: 3 * time.Minute, MinDistanceM: 100, MinPings: 2}

// Trip is an open or closed trip.
type Trip struct {
	ID           uuid.UUID // event_id of the ping that started it
	StartedAt    time.Time
	StartLat     float64
	StartLon     float64
	LastMovingAt time.Time
	EndLat       float64 // position of the last moving ping
	EndLon       float64
	DistanceM    float64
	PingCount    int // moving pings in the trip
	MaxSpeedKPH  float64
}

// Qualifies reports whether the trip is long enough to keep.
func (t *Trip) Qualifies(cfg Config) bool {
	return t.PingCount >= cfg.MinPings && t.DistanceM >= cfg.MinDistanceM
}

// State is what the consumer knows about one vehicle.
type State struct {
	VehicleID string
	// Known is false for a vehicle with no stored state yet.
	Known          bool
	LastRecordedAt time.Time
	LastLat        float64
	LastLon        float64
	InsideFences   []string  // sorted
	StoppedSince   time.Time // zero while moving
	Trip           *Trip     // nil when no trip is open
}

// Alert is a geofence transition.
type Alert struct {
	AlertID    uuid.UUID
	EventID    uuid.UUID
	VehicleID  string
	GeofenceID string
	Kind       string // "enter" or "exit"
	Lat, Lon   float64
	RecordedAt time.Time
}

// TripChange is a trip row to upsert. EndedAt is zero while the trip is open.
type TripChange struct {
	VehicleID string
	Trip      Trip
	EndedAt   time.Time
}

// Result is what one Apply call produced.
type Result struct {
	Alerts []Alert
	Trips  []TripChange // in the order they must be written (a close before the next open)
	// Changed is true if State changed and must be written back.
	Changed bool
	// Late counts pings skipped because they were not newer than the state.
	Late int
}

// Fences answers which geofences contain a point. *geofence.Set implements it.
type Fences interface {
	Containing(lat, lon float64) []string
}

// Apply runs a vehicle's newly inserted pings through the state machine, updating st in place.
// pings must all belong to st.VehicleID; Apply sorts them by recorded_at.
func Apply(cfg Config, fences Fences, st *State, pings []ping.Ping) Result {
	sorted := slices.Clone(pings)
	slices.SortStableFunc(sorted, func(a, b ping.Ping) int {
		if c := a.RecordedAt.Compare(b.RecordedAt); c != 0 {
			return c
		}
		return strings.Compare(a.EventID.String(), b.EventID.String())
	})

	var res Result
	for _, p := range sorted {
		if st.Known && !p.RecordedAt.After(st.LastRecordedAt) {
			res.Late++
			continue
		}
		applyFences(fences, st, p, &res)
		applyTrip(cfg, st, p, &res)

		st.Known = true
		st.LastRecordedAt = p.RecordedAt
		st.LastLat, st.LastLon = p.Lat, p.Lon
		res.Changed = true
	}

	// Upsert the open trip once per batch, once it qualifies (qualifying only ever becomes true).
	if res.Changed && st.Trip != nil && st.Trip.Qualifies(cfg) {
		res.Trips = append(res.Trips, TripChange{VehicleID: st.VehicleID, Trip: *st.Trip})
	}
	return res
}

func applyFences(fences Fences, st *State, p ping.Ping, res *Result) {
	now := fences.Containing(p.Lat, p.Lon)
	for _, id := range st.InsideFences {
		if !slices.Contains(now, id) {
			res.Alerts = append(res.Alerts, newAlert(p, id, "exit"))
		}
	}
	for _, id := range now {
		if !slices.Contains(st.InsideFences, id) {
			res.Alerts = append(res.Alerts, newAlert(p, id, "enter"))
		}
	}
	st.InsideFences = now
}

func newAlert(p ping.Ping, fenceID, kind string) Alert {
	return Alert{
		AlertID:    AlertID(p.EventID, fenceID, kind),
		EventID:    p.EventID,
		VehicleID:  p.VehicleID,
		GeofenceID: fenceID,
		Kind:       kind,
		Lat:        p.Lat,
		Lon:        p.Lon,
		RecordedAt: p.RecordedAt,
	}
}

// AlertID is the deterministic alert ID: UUIDv5 of event_id, geofence_id and kind.
func AlertID(eventID uuid.UUID, fenceID, kind string) uuid.UUID {
	return uuid.NewSHA1(alertNamespace, []byte(eventID.String()+"|"+fenceID+"|"+kind))
}

func applyTrip(cfg Config, st *State, p ping.Ping, res *Result) {
	speed := speedOf(st, p)
	moving := speed > cfg.MovingKPH

	// A stop (or silence) of StopAfter since the last moving ping ends the trip at that ping.
	if st.Trip != nil && p.RecordedAt.Sub(st.Trip.LastMovingAt) >= cfg.StopAfter {
		closeTrip(cfg, st, res)
	}

	if !moving {
		if st.StoppedSince.IsZero() {
			st.StoppedSince = p.RecordedAt
		}
		return
	}
	st.StoppedSince = time.Time{}

	if st.Trip == nil {
		st.Trip = &Trip{
			ID:           p.EventID,
			StartedAt:    p.RecordedAt,
			StartLat:     p.Lat,
			StartLon:     p.Lon,
			LastMovingAt: p.RecordedAt,
			EndLat:       p.Lat,
			EndLon:       p.Lon,
			PingCount:    1,
			MaxSpeedKPH:  speed,
		}
		return
	}
	t := st.Trip
	t.DistanceM += HaversineM(st.LastLat, st.LastLon, p.Lat, p.Lon)
	t.PingCount++
	t.LastMovingAt = p.RecordedAt
	t.EndLat, t.EndLon = p.Lat, p.Lon
	t.MaxSpeedKPH = max(t.MaxSpeedKPH, speed)
}

// closeTrip ends the open trip at its last moving ping. A trip that doesn't qualify is discarded.
func closeTrip(cfg Config, st *State, res *Result) {
	if st.Trip.Qualifies(cfg) {
		res.Trips = append(res.Trips, TripChange{VehicleID: st.VehicleID, Trip: *st.Trip, EndedAt: st.Trip.LastMovingAt})
	}
	st.Trip = nil
}

// CloseIdle closes a quiet vehicle's open trip. It returns the row to write, or nil.
func CloseIdle(cfg Config, st *State) *TripChange {
	if st.Trip == nil {
		return nil
	}
	var res Result
	closeTrip(cfg, st, &res)
	if len(res.Trips) == 0 {
		return nil
	}
	return &res.Trips[0]
}

// speedOf uses the reported speed, or derives it from the previous position when the ping has none.
func speedOf(st *State, p ping.Ping) float64 {
	if p.SpeedKPH != nil {
		return *p.SpeedKPH
	}
	if !st.Known {
		return 0
	}
	dt := p.RecordedAt.Sub(st.LastRecordedAt).Hours()
	if dt <= 0 {
		return 0
	}
	return HaversineM(st.LastLat, st.LastLon, p.Lat, p.Lon) / 1000 / dt
}

// HaversineM is the great-circle distance in metres.
func HaversineM(lat1, lon1, lat2, lon2 float64) float64 {
	const r = 6371008.8 // mean Earth radius, metres
	toRad := math.Pi / 180
	dLat := (lat2 - lat1) * toRad
	dLon := (lon2 - lon1) * toRad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*toRad)*math.Cos(lat2*toRad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * r * math.Asin(math.Min(1, math.Sqrt(a)))
}

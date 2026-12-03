// Package live defines the Redis keys, channels and message shapes shared by the consumer (writer) and
// mapapi (reader). Redis is a cache derived from the event log, never a source of truth.
package live

import "time"

const (
	// PositionsHash: field = vehicle ID, value = Position JSON (without ID). One HGETALL is the snapshot.
	PositionsHash = "vehicles:pos"
	// TimestampsHash: field = vehicle ID, value = recorded_at in Unix microseconds. The "newer only"
	// check compares against it.
	TimestampsHash = "vehicles:ts"
	// PositionsChannel carries a Position (with ID) every time a vehicle's stored position changes.
	PositionsChannel = "positions"
	// AlertsChannel carries an Alert for each geofence alert published from the outbox. Delivery is
	// at-least-once: subscribers dedupe by alert_id.
	AlertsChannel = "alerts"
)

// TimeFormat is RFC 3339 with milliseconds: what the map needs, and parseable by every browser
// (Date.parse is only specified for up to 3 fractional digits).
const TimeFormat = "2006-01-02T15:04:05.000Z07:00"

// FormatTime formats t in UTC with TimeFormat.
func FormatTime(t time.Time) string { return t.UTC().Format(TimeFormat) }

// Position is a vehicle's last known position.
type Position struct {
	ID         string   `json:"id,omitempty"` // omitted in the hash, where the field name is the ID
	Lat        float64  `json:"lat"`
	Lon        float64  `json:"lon"`
	SpeedKPH   *float64 `json:"speed_kph,omitempty"`
	Heading    *float64 `json:"heading,omitempty"`
	RecordedAt string   `json:"recorded_at"`
}

// Alert is a published geofence alert.
type Alert struct {
	AlertID      string  `json:"alert_id"`
	VehicleID    string  `json:"vehicle_id"`
	GeofenceID   string  `json:"geofence_id"`
	GeofenceName string  `json:"geofence_name"`
	Kind         string  `json:"kind"` // "enter" or "exit"
	Lat          float64 `json:"lat"`
	Lon          float64 `json:"lon"`
	RecordedAt   string  `json:"recorded_at"`
	PublishedAt  string  `json:"published_at"`
}

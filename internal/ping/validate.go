package ping

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	// MaxClockSkew is how far in the future recorded_at may be, for device clock drift.
	MaxClockSkew = 5 * time.Second
	// MaxVehicleIDLen bounds the partition key and the indexed column.
	MaxVehicleIDLen = 64
	// MaxSpeedKPH is faster than any road vehicle; a higher reading is a GPS glitch.
	MaxSpeedKPH = 300
)

// FieldError is one problem with one field. Field uses the JSON field name.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

func (e FieldError) Error() string {
	return e.Field + ": " + e.Message
}

// ValidationError lists every problem in a ping, so a client can fix them all at once.
type ValidationError struct {
	Problems []FieldError `json:"errors"`
}

func (e *ValidationError) Error() string {
	msgs := make([]string, len(e.Problems))
	for i, p := range e.Problems {
		msgs[i] = p.Error()
	}
	return "invalid ping: " + strings.Join(msgs, "; ")
}

// Validate checks p against the current time. See ValidateAt.
func (p Ping) Validate() error {
	return p.ValidateAt(time.Now())
}

// ValidateAt checks every field, using now for the skew check, and returns nil or a *ValidationError.
// recorded_at has no lower bound: pings buffered offline and sent late are still real.
func (p Ping) ValidateAt(now time.Time) error {
	var problems []FieldError
	add := func(field, format string, args ...any) {
		problems = append(problems, FieldError{Field: field, Message: fmt.Sprintf(format, args...)})
	}

	if p.V != SchemaVersion {
		add("v", "unsupported schema version %d (this reader supports %d)", p.V, SchemaVersion)
	}

	switch {
	case p.EventID == uuid.Nil:
		add("event_id", "is required")
	case p.EventID.Variant() != uuid.RFC4122:
		add("event_id", "must be an RFC 9562 UUID, got variant %s", p.EventID.Variant())
	case p.EventID.Version() != 7:
		add("event_id", "must be a UUIDv7, got version %d", p.EventID.Version())
	}

	switch {
	case p.VehicleID == "":
		add("vehicle_id", "is required")
	case len(p.VehicleID) > MaxVehicleIDLen:
		add("vehicle_id", "must be at most %d bytes, got %d", MaxVehicleIDLen, len(p.VehicleID))
	case !validVehicleID(p.VehicleID):
		add("vehicle_id", "may contain only letters, digits, '-', '_' and '.', got %q", p.VehicleID)
	}

	switch {
	case p.RecordedAt.IsZero():
		add("recorded_at", "is required")
	case p.RecordedAt.After(now.Add(MaxClockSkew)):
		add("recorded_at", "is %s in the future (more than the allowed clock skew of %s)",
			p.RecordedAt.Sub(now).Round(time.Millisecond), MaxClockSkew)
	}

	// NaN fails every comparison, so a plain range check would let it through.
	if !finite(p.Lat) || p.Lat < -90 || p.Lat > 90 {
		add("lat", "must be between -90 and 90, got %v", p.Lat)
	}
	if !finite(p.Lon) || p.Lon < -180 || p.Lon > 180 {
		add("lon", "must be between -180 and 180, got %v", p.Lon)
	}

	if s := p.SpeedKPH; s != nil && (!finite(*s) || *s < 0 || *s > MaxSpeedKPH) {
		add("speed_kph", "must be between 0 and %d, got %v", MaxSpeedKPH, *s)
	}
	if h := p.Heading; h != nil && (!finite(*h) || *h < 0 || *h >= 360) {
		add("heading", "must be at least 0 and less than 360, got %v", *h)
	}

	if len(problems) > 0 {
		return &ValidationError{Problems: problems}
	}
	return nil
}

// validVehicleID allows plain ASCII only, so look-alike IDs can't split one vehicle in two.
func validVehicleID(s string) bool {
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
		default:
			return false
		}
	}
	return true
}

func finite(f float64) bool {
	return !math.IsNaN(f) && !math.IsInf(f, 0)
}

// Package ping defines the GPS ping event shared by the simulator, ingest API and consumer (ADR-0002).
//
// Producers must create event_id (a canonical UUIDv7) once per reading and reuse it on every retry,
// send recorded_at from the device clock as RFC 3339 with an offset, and key messages with [Ping.Key].
package ping

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"time"

	"github.com/google/uuid"
)

// SchemaVersion is the ping format version. Bump it for any change a v1 reader would misread.
const SchemaVersion = 1

// Ping is one GPS position report from one vehicle.
type Ping struct {
	// V is the schema version. Always SchemaVersion for pings created by this package.
	V int `json:"v"`
	// EventID identifies this ping across retries: the deduplication key.
	EventID uuid.UUID `json:"event_id"`
	// VehicleID is the stable identifier of the vehicle, and the partition key.
	VehicleID string `json:"vehicle_id"`
	// RecordedAt is the device's reading time, in UTC with microsecond precision.
	RecordedAt time.Time `json:"recorded_at"`
	// Lat and Lon are WGS 84 degrees.
	Lat float64 `json:"lat"`
	Lon float64 `json:"lon"`
	// SpeedKPH and Heading are optional; nil means not reported, unlike 0.
	SpeedKPH *float64 `json:"speed_kph,omitempty"`
	// Heading is degrees clockwise from true north, in [0, 360).
	Heading *float64 `json:"heading,omitempty"`
}

// Key returns the Kafka message key. Keying by vehicle keeps each vehicle's pings in order.
func (p Ping) Key() []byte {
	return []byte(p.VehicleID)
}

// wire mirrors Ping with pointer fields, so a missing field differs from a zero value.
type wire struct {
	V          *int     `json:"v"`
	EventID    *string  `json:"event_id"`
	VehicleID  *string  `json:"vehicle_id"`
	RecordedAt *string  `json:"recorded_at"`
	Lat        *float64 `json:"lat"`
	Lon        *float64 `json:"lon"`
	SpeedKPH   *float64 `json:"speed_kph"`
	Heading    *float64 `json:"heading"`
}

// wireFields is the exact set of allowed JSON keys, taken from wire's tags.
var wireFields = func() map[string]bool {
	t := reflect.TypeFor[wire]()
	fields := make(map[string]bool, t.NumField())
	for i := range t.NumField() {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("json"), ",")
		fields[name] = true
	}
	return fields
}()

// Decode parses one ping strictly, unlike encoding/json alone: keys must match exactly (case
// included), unknown and repeated keys are rejected, required fields must be present and non-null,
// event_id must be a canonical UUID and recorded_at RFC 3339 with an offset. recorded_at is
// normalised to UTC microseconds. Ranges and clock skew are [Ping.Validate]'s job.
//
// Bad JSON returns a decoding error; bad or missing values return a *ValidationError.
func Decode(data []byte) (Ping, error) {
	if err := checkKeys(data); err != nil {
		return Ping{}, fmt.Errorf("decode ping: %w", err)
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	var w wire
	if err := dec.Decode(&w); err != nil {
		return Ping{}, fmt.Errorf("decode ping: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Ping{}, errors.New("decode ping: unexpected data after the JSON object")
	}

	var p Ping
	var problems []FieldError
	required := func(field string) {
		problems = append(problems, FieldError{Field: field, Message: "is required"})
	}

	if w.V == nil {
		required("v")
	} else {
		p.V = *w.V
	}

	if w.EventID == nil {
		required("event_id")
	} else if id, err := parseEventID(*w.EventID); err != nil {
		problems = append(problems, FieldError{Field: "event_id", Message: err.Error()})
	} else {
		p.EventID = id
	}

	if w.VehicleID == nil {
		required("vehicle_id")
	} else {
		p.VehicleID = *w.VehicleID
	}

	if w.RecordedAt == nil {
		required("recorded_at")
	} else if t, err := time.Parse(time.RFC3339Nano, *w.RecordedAt); err != nil {
		problems = append(problems, FieldError{
			Field:   "recorded_at",
			Message: fmt.Sprintf("must be RFC 3339 with a UTC offset (e.g. 2026-11-28T09:15:30.123Z), got %q", *w.RecordedAt),
		})
	} else {
		p.RecordedAt = t.UTC().Truncate(time.Microsecond)
	}

	if w.Lat == nil {
		required("lat")
	} else {
		p.Lat = *w.Lat
	}
	if w.Lon == nil {
		required("lon")
	} else {
		p.Lon = *w.Lon
	}

	p.SpeedKPH = w.SpeedKPH
	p.Heading = w.Heading

	if len(problems) > 0 {
		return Ping{}, &ValidationError{Problems: problems}
	}
	return p, nil
}

// checkKeys rejects top-level keys that aren't an exact field name or that appear twice.
func checkKeys(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return errors.New("a ping must be a JSON object")
	}

	seen := make(map[string]bool, len(wireFields))
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := tok.(string)
		if !ok {
			return fmt.Errorf("unexpected token %v", tok)
		}
		if !wireFields[key] {
			return fmt.Errorf("unknown field %q (field names are case-sensitive)", key)
		}
		if seen[key] {
			return fmt.Errorf("duplicate field %q", key)
		}
		seen[key] = true

		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return err
		}
	}
	if _, err := dec.Token(); err != nil { // the closing '}'
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the JSON object")
	}
	return nil
}

// parseEventID accepts only the canonical 36-character form, not uuid.Parse's other spellings.
func parseEventID(s string) (uuid.UUID, error) {
	if len(s) != 36 {
		return uuid.Nil, fmt.Errorf("must be a canonical UUID (36 characters, hyphenated), got %q", s)
	}
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, fmt.Errorf("must be a canonical UUID, got %q", s)
	}
	return id, nil
}

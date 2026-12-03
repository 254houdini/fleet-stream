package ping

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

// now is the receiver clock used by every ValidateAt test.
var now = time.Date(2026, 11, 28, 9, 0, 0, 0, time.UTC)

func ptr(f float64) *float64 { return &f }

// validPing returns a ping that passes ValidateAt(now). Each test case changes one thing.
func validPing() Ping {
	return Ping{
		V:          SchemaVersion,
		EventID:    uuid.MustParse("01a22170-2fcb-7abc-8123-456789abcdef"),
		VehicleID:  "veh-0042",
		RecordedAt: now.Add(-time.Second),
		Lat:        -1.286389,
		Lon:        36.817223,
		SpeedKPH:   ptr(42.5),
		Heading:    ptr(87),
	}
}

// problemFields returns the JSON field names a ValidationError reports, or fails the test if
// err is some other error.
func problemFields(t *testing.T, err error) []string {
	t.Helper()
	if err == nil {
		return nil
	}
	var verr *ValidationError
	if !errors.As(err, &verr) {
		t.Fatalf("want *ValidationError, got %T: %v", err, err)
	}
	fields := make([]string, len(verr.Problems))
	for i, p := range verr.Problems {
		fields[i] = p.Field
	}
	return fields
}

func TestValidateAt(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Ping)
		want   []string // fields reported invalid; nil means valid
	}{
		{"valid", func(p *Ping) {}, nil},

		{"lat exactly 90", func(p *Ping) { p.Lat = 90 }, nil},
		{"lat exactly -90", func(p *Ping) { p.Lat = -90 }, nil},
		{"lat just above 90", func(p *Ping) { p.Lat = 90.000001 }, []string{"lat"}},
		{"lat just below -90", func(p *Ping) { p.Lat = -90.000001 }, []string{"lat"}},
		{"lat NaN", func(p *Ping) { p.Lat = math.NaN() }, []string{"lat"}},
		{"lat zero (equator is real)", func(p *Ping) { p.Lat = 0 }, nil},

		{"lon exactly -180", func(p *Ping) { p.Lon = -180 }, nil},
		{"lon exactly 180", func(p *Ping) { p.Lon = 180 }, nil},
		{"lon just below -180", func(p *Ping) { p.Lon = -180.000001 }, []string{"lon"}},
		{"lon +Inf", func(p *Ping) { p.Lon = math.Inf(1) }, []string{"lon"}},

		{"vehicle_id empty", func(p *Ping) { p.VehicleID = "" }, []string{"vehicle_id"}},
		{"vehicle_id at max length", func(p *Ping) { p.VehicleID = strings.Repeat("a", MaxVehicleIDLen) }, nil},
		{"vehicle_id too long", func(p *Ping) { p.VehicleID = strings.Repeat("a", MaxVehicleIDLen+1) }, []string{"vehicle_id"}},
		{"vehicle_id trailing space", func(p *Ping) { p.VehicleID = "veh-0042 " }, []string{"vehicle_id"}},
		{"vehicle_id non-ASCII", func(p *Ping) { p.VehicleID = "veh-ОО42" }, []string{"vehicle_id"}}, // Cyrillic O

		{"event_id nil", func(p *Ping) { p.EventID = uuid.Nil }, []string{"event_id"}},
		{"event_id v4", func(p *Ping) { p.EventID = uuid.MustParse("9b2c7e4a-3f1d-4c6b-9a8e-2d5f7c1b0e3a") }, []string{"event_id"}},
		{"event_id wrong variant", func(p *Ping) { p.EventID = uuid.MustParse("01a22170-2fcb-7abc-c123-456789abcdef") }, []string{"event_id"}},
		{"event_id fresh v7", func(p *Ping) { p.EventID = uuid.Must(uuid.NewV7()) }, nil},

		{"recorded_at zero", func(p *Ping) { p.RecordedAt = time.Time{} }, []string{"recorded_at"}},
		{"recorded_at 1s in the future", func(p *Ping) { p.RecordedAt = now.Add(time.Second) }, nil},
		{"recorded_at exactly at skew limit", func(p *Ping) { p.RecordedAt = now.Add(MaxClockSkew) }, nil},
		{"recorded_at just past skew limit", func(p *Ping) { p.RecordedAt = now.Add(MaxClockSkew + time.Microsecond) }, []string{"recorded_at"}},
		{"recorded_at 1h in the future", func(p *Ping) { p.RecordedAt = now.Add(time.Hour) }, []string{"recorded_at"}},
		{"recorded_at 1 day old (buffered offline)", func(p *Ping) { p.RecordedAt = now.Add(-24 * time.Hour) }, nil},

		{"v missing (0)", func(p *Ping) { p.V = 0 }, []string{"v"}},
		{"v from the future", func(p *Ping) { p.V = 2 }, []string{"v"}},

		{"speed absent", func(p *Ping) { p.SpeedKPH = nil }, nil},
		{"speed zero (stopped)", func(p *Ping) { p.SpeedKPH = ptr(0) }, nil},
		{"speed negative", func(p *Ping) { p.SpeedKPH = ptr(-1) }, []string{"speed_kph"}},
		{"speed implausible", func(p *Ping) { p.SpeedKPH = ptr(MaxSpeedKPH + 1) }, []string{"speed_kph"}},

		{"heading absent", func(p *Ping) { p.Heading = nil }, nil},
		{"heading zero (north)", func(p *Ping) { p.Heading = ptr(0) }, nil},
		{"heading 359.99", func(p *Ping) { p.Heading = ptr(359.99) }, nil},
		{"heading 360", func(p *Ping) { p.Heading = ptr(360) }, []string{"heading"}},

		{"reports every problem at once", func(p *Ping) {
			p.Lat, p.Lon, p.VehicleID = 91, 181, ""
		}, []string{"vehicle_id", "lat", "lon"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := validPing()
			tt.mutate(&p)
			err := p.ValidateAt(now)
			if got := problemFields(t, err); !slices.Equal(got, tt.want) {
				t.Errorf("invalid fields = %v, want %v (err: %v)", got, tt.want, err)
			}
		})
	}
}

func TestDecode(t *testing.T) {
	const valid = `{"v":1,"event_id":"01a22170-2fcb-7abc-8123-456789abcdef","vehicle_id":"veh-0042",` +
		`"recorded_at":"2026-11-28T09:15:30.123Z","lat":-1.286389,"lon":36.817223}`

	tests := []struct {
		name       string
		input      string
		wantFields []string // fields in the *ValidationError
		wantDecode bool     // want a plain decoding error (malformed JSON, wrong type, unknown field)
	}{
		{name: "valid, optional fields absent", input: valid},
		{name: "offset other than Z", input: strings.Replace(valid, "09:15:30.123Z", "12:15:30.123+03:00", 1)},
		{name: "uppercase UUID", input: strings.Replace(valid, "01a22170-2fcb-7abc", "01A22170-2FCB-7ABC", 1)},

		{name: "lat missing", input: strings.Replace(valid, `"lat":-1.286389,`, "", 1), wantFields: []string{"lat"}},
		{name: "lat null", input: strings.Replace(valid, `"lat":-1.286389`, `"lat":null`, 1), wantFields: []string{"lat"}},
		{name: "everything missing", input: `{}`, wantFields: []string{"v", "event_id", "vehicle_id", "recorded_at", "lat", "lon"}},

		{name: "timestamp without offset", input: strings.Replace(valid, "09:15:30.123Z", "09:15:30.123", 1), wantFields: []string{"recorded_at"}},
		{name: "timestamp as unix number", input: strings.Replace(valid, `"2026-11-28T09:15:30.123Z"`, "1795850130", 1), wantDecode: true},
		{name: "event_id unhyphenated", input: strings.Replace(valid, "01a22170-2fcb-7abc-8123-456789abcdef", "01a221702fcb7abc8123456789abcdef", 1), wantFields: []string{"event_id"}},
		{name: "event_id garbage", input: strings.Replace(valid, "01a22170-2fcb-7abc-8123-456789abcdef", "not-a-uuid-not-a-uuid-not-a-uuid-xxx", 1), wantFields: []string{"event_id"}},

		{name: "camelCase field name", input: strings.Replace(valid, `"vehicle_id"`, `"vehicleId"`, 1), wantDecode: true},
		{name: "upper-case field name", input: strings.Replace(valid, `"vehicle_id"`, `"VEHICLE_ID"`, 1), wantDecode: true},
		{name: "duplicate key", input: strings.Replace(valid, `"lat":-1.286389`, `"lat":1,"lat":2`, 1), wantDecode: true},
		{name: "duplicate key, different case", input: strings.Replace(valid, `"lat":-1.286389`, `"lat":1,"Lat":2`, 1), wantDecode: true},
		{name: "object where a number belongs", input: strings.Replace(valid, `-1.286389`, `{"deg":-1.28}`, 1), wantDecode: true},
		{name: "array where a number belongs", input: strings.Replace(valid, `-1.286389`, `[-1.28]`, 1), wantDecode: true},
		{name: "top-level array", input: "[" + valid + "]", wantDecode: true},
		{name: "lat as string", input: strings.Replace(valid, `-1.286389`, `"-1.286389"`, 1), wantDecode: true},
		{name: "trailing data", input: valid + `{}`, wantDecode: true},
		{name: "not JSON", input: `vehicle=veh-0042`, wantDecode: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Decode([]byte(tt.input))
			var verr *ValidationError
			switch {
			case tt.wantDecode:
				if err == nil || errors.As(err, &verr) {
					t.Fatalf("want a decoding error, got %v", err)
				}
			default:
				if got := problemFields(t, err); !slices.Equal(got, tt.wantFields) {
					t.Errorf("invalid fields = %v, want %v (err: %v)", got, tt.wantFields, err)
				}
			}
		})
	}
}

func TestDecodeNormalisesTime(t *testing.T) {
	in := `{"v":1,"event_id":"01a22170-2fcb-7abc-8123-456789abcdef","vehicle_id":"veh-0042",` +
		`"recorded_at":"2026-11-28T12:15:30.1234567+03:00","lat":-1.286389,"lon":36.817223}`
	p, err := Decode([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, 11, 28, 9, 15, 30, 123456000, time.UTC)
	if !p.RecordedAt.Equal(want) || p.RecordedAt.Location() != time.UTC {
		t.Errorf("RecordedAt = %v, want %v (UTC, truncated to microseconds)", p.RecordedAt, want)
	}
}

func TestJSONRoundTrip(t *testing.T) {
	withOptional := validPing()
	withoutOptional := validPing()
	withoutOptional.SpeedKPH, withoutOptional.Heading = nil, nil
	zeroOptional := validPing()
	zeroOptional.SpeedKPH, zeroOptional.Heading = ptr(0), ptr(0) // must survive, not be dropped

	tests := []struct {
		name string
		in   Ping
	}{
		{"with optional fields", withOptional},
		{"without optional fields", withoutOptional},
		{"optional fields zero", zeroOptional},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := json.Marshal(tt.in)
			if err != nil {
				t.Fatal(err)
			}
			got, err := Decode(data)
			if err != nil {
				t.Fatalf("Decode(%s): %v", data, err)
			}
			if !reflect.DeepEqual(got, tt.in) {
				t.Errorf("round trip changed the ping\n got: %+v\nwant: %+v\njson: %s", got, tt.in, data)
			}
		})
	}
}

// TestGoldenV1 is the cross-language contract: the simulator's tests decode the same file.
// If this test fails, the wire format changed. Bump SchemaVersion instead of editing the file.
func TestGoldenV1(t *testing.T) {
	data, err := os.ReadFile("testdata/ping_v1.json")
	if err != nil {
		t.Fatal(err)
	}

	got, err := Decode(data)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	want := Ping{
		V:          1,
		EventID:    uuid.MustParse("01a22170-2fcb-7abc-8123-456789abcdef"),
		VehicleID:  "veh-0042",
		RecordedAt: time.Date(2026, 11, 28, 9, 15, 30, 123456000, time.UTC),
		Lat:        -1.286389,
		Lon:        36.817223,
		SpeedKPH:   ptr(42.5),
		Heading:    ptr(87),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("decoded golden ping\n got: %+v\nwant: %+v", got, want)
	}

	// The other direction: what Go writes must have the golden file's field names and values.
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var goldenFields, encodedFields map[string]any
	if err := json.Unmarshal(data, &goldenFields); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &encodedFields); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(encodedFields, goldenFields) {
		t.Errorf("encoding differs from golden file\n got: %v\nwant: %v", encodedFields, goldenFields)
	}
}

func TestKey(t *testing.T) {
	a, b := validPing(), validPing()
	b.EventID = uuid.Must(uuid.NewV7())
	b.Lat = 0

	if string(a.Key()) != "veh-0042" {
		t.Errorf("Key() = %q, want the vehicle ID", a.Key())
	}
	if string(a.Key()) != string(b.Key()) {
		t.Errorf("two pings from one vehicle have different keys: %q vs %q", a.Key(), b.Key())
	}
}

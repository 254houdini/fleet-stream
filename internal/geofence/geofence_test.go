package geofence

import (
	"slices"
	"strings"
	"testing"
)

const square = `{"type":"FeatureCollection","features":[
 {"type":"Feature","properties":{"id":"sq","name":"Square"},
  "geometry":{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]]]}},
 {"type":"Feature","properties":{"id":"c","name":"C shape"},
  "geometry":{"type":"Polygon","coordinates":[[[20,0],[30,0],[30,3],[23,3],[23,7],[30,7],[30,10],[20,10],[20,0]]]}}
]}`

func mustParse(t *testing.T, s string) *Set {
	t.Helper()
	set, err := Parse([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return set
}

func TestContains(t *testing.T) {
	set := mustParse(t, square)
	sq, c := &set.Fences[1], &set.Fences[0] // sorted by id: "c", "sq"

	tests := []struct {
		name     string
		fence    *Fence
		lon, lat float64
		want     bool
	}{
		{"square: centre", sq, 5, 5, true},
		{"square: near a corner, inside", sq, 0.001, 0.001, true},
		{"square: on a vertex", sq, 0, 0, false},
		{"square: on an edge", sq, 5, 0, false},
		{"square: on the closing edge", sq, 0, 5, false},
		{"square: just outside", sq, 10.0001, 5, false},
		{"square: far away", sq, 100, -50, false},

		{"C: in the solid part", c, 21, 5, true},
		{"C: in the top arm", c, 28, 8.5, true},
		{"C: inside the notch (outside the shape)", c, 27, 5, false},
		{"C: on the notch's inner edge", c, 23, 5, false},
		{"C: level with a horizontal edge, inside", c, 21, 3, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.fence.Contains(tt.lat, tt.lon); got != tt.want {
				t.Errorf("Contains(lat=%v, lon=%v) = %v, want %v", tt.lat, tt.lon, got, tt.want)
			}
		})
	}
}

func TestContainingSortedAndOverlapping(t *testing.T) {
	set := mustParse(t, `{"type":"FeatureCollection","features":[
	 {"type":"Feature","properties":{"id":"b","name":"B"},"geometry":{"type":"Polygon","coordinates":[[[0,0],[4,0],[4,4],[0,4],[0,0]]]}},
	 {"type":"Feature","properties":{"id":"a","name":"A"},"geometry":{"type":"Polygon","coordinates":[[[2,2],[6,2],[6,6],[2,6],[2,2]]]}}]}`)

	if got := set.Containing(3, 3); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("overlap: got %v, want [a b]", got)
	}
	if got := set.Containing(1, 1); !slices.Equal(got, []string{"b"}) {
		t.Errorf("only b: got %v", got)
	}
	if got := set.Containing(50, 50); got != nil {
		t.Errorf("none: got %v", got)
	}
	if set.Name("a") != "A" || set.Name("zzz") != "" {
		t.Errorf("Name lookup wrong")
	}
}

func TestParseRejects(t *testing.T) {
	poly := func(props, geomType, coords string) string {
		return `{"type":"FeatureCollection","features":[{"type":"Feature","properties":` + props +
			`,"geometry":{"type":"` + geomType + `","coordinates":` + coords + `}}]}`
	}
	ok := `[[[0,0],[1,0],[1,1],[0,0]]]`
	tests := []struct{ name, doc, wantErr string }{
		{"not a collection", `{"type":"Feature"}`, "FeatureCollection"},
		{"no features", `{"type":"FeatureCollection","features":[]}`, "no features"},
		{"missing id", poly(`{"name":"x"}`, "Polygon", ok), "properties.id"},
		{"missing name", poly(`{"id":"x"}`, "Polygon", ok), "properties.name"},
		{"multipolygon", poly(`{"id":"x","name":"x"}`, "MultiPolygon", `[`+ok+`]`), "MultiPolygon"},
		{"hole", poly(`{"id":"x","name":"x"}`, "Polygon", `[[[0,0],[9,0],[9,9],[0,0]],[[1,1],[2,1],[2,2],[1,1]]]`), "holes"},
		{"open ring", poly(`{"id":"x","name":"x"}`, "Polygon", `[[[0,0],[1,0],[1,1],[0,1]]]`), "not closed"},
		{"too few points", poly(`{"id":"x","name":"x"}`, "Polygon", `[[[0,0],[1,0],[0,0]]]`), "at least 4"},
		{"bad latitude", poly(`{"id":"x","name":"x"}`, "Polygon", `[[[0,0],[1,95],[1,1],[0,0]]]`), "valid [lon, lat]"},
		{"duplicate id", `{"type":"FeatureCollection","features":[
		   {"type":"Feature","properties":{"id":"x","name":"x"},"geometry":{"type":"Polygon","coordinates":` + ok + `}},
		   {"type":"Feature","properties":{"id":"x","name":"y"},"geometry":{"type":"Polygon","coordinates":` + ok + `}}]}`, "duplicate id"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.doc))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("err = %v, want it to mention %q", err, tt.wantErr)
			}
		})
	}
}

// The real file must load: a broken geofences.geojson would stop the consumer at startup.
func TestProjectGeofencesFile(t *testing.T) {
	set, err := Load("../../deploy/geofences.geojson")
	if err != nil {
		t.Fatal(err)
	}
	if len(set.Fences) < 4 {
		t.Errorf("got %d fences, want at least 4", len(set.Fences))
	}
	// Nairobi CBD (Kenyatta Avenue) must be inside the CBD fence.
	if got := set.Containing(-1.2841, 36.8219); !slices.Contains(got, "cbd") {
		t.Errorf("Kenyatta Avenue: got %v, want it inside cbd", got)
	}
}

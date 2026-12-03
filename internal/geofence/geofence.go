// Package geofence loads polygon geofences from GeoJSON and finds the fences containing a point.
// Polygons have one outer ring, lon/lat are treated as flat x/y (fine at city scale), and a point on
// an edge or vertex is outside (ADR-0004).
package geofence

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
)

// Fence is one polygon geofence.
type Fence struct {
	ID   string
	Name string
	// Ring holds the outer ring's vertices as [lon, lat] pairs, without the closing duplicate point.
	Ring [][2]float64

	minLon, maxLon, minLat, maxLat float64
}

// Set is a validated collection of fences.
type Set struct {
	Fences []Fence
	// GeoJSON is the source document, served unchanged to the map.
	GeoJSON []byte
}

// Load reads and validates a GeoJSON FeatureCollection file.
func Load(path string) (*Set, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	s, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

type featureCollection struct {
	Type     string `json:"type"`
	Features []struct {
		Type       string `json:"type"`
		Properties struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"properties"`
		Geometry struct {
			Type        string          `json:"type"`
			Coordinates json.RawMessage `json:"coordinates"`
		} `json:"geometry"`
	} `json:"features"`
}

// Parse validates a GeoJSON FeatureCollection of Polygon features. Each feature needs a unique,
// non-empty properties.id and a properties.name, and a single closed ring of at least 4 positions.
func Parse(data []byte) (*Set, error) {
	var fc featureCollection
	if err := json.Unmarshal(data, &fc); err != nil {
		return nil, fmt.Errorf("geofences: %w", err)
	}
	if fc.Type != "FeatureCollection" {
		return nil, fmt.Errorf("geofences: type must be FeatureCollection, got %q", fc.Type)
	}
	if len(fc.Features) == 0 {
		return nil, errors.New("geofences: no features")
	}

	s := &Set{GeoJSON: data}
	seen := map[string]bool{}
	for i, f := range fc.Features {
		id := f.Properties.ID
		where := fmt.Sprintf("geofences: feature %d (%q)", i, id)
		switch {
		case f.Type != "Feature":
			return nil, fmt.Errorf("%s: type must be Feature", where)
		case id == "":
			return nil, fmt.Errorf("%s: properties.id is required", where)
		case seen[id]:
			return nil, fmt.Errorf("%s: duplicate id", where)
		case f.Properties.Name == "":
			return nil, fmt.Errorf("%s: properties.name is required", where)
		case f.Geometry.Type != "Polygon":
			return nil, fmt.Errorf("%s: geometry must be a Polygon, got %q (MultiPolygon is not supported)", where, f.Geometry.Type)
		}
		seen[id] = true

		var rings [][][]float64
		if err := json.Unmarshal(f.Geometry.Coordinates, &rings); err != nil {
			return nil, fmt.Errorf("%s: coordinates: %w", where, err)
		}
		if len(rings) != 1 {
			return nil, fmt.Errorf("%s: want exactly one ring, got %d (holes are not supported)", where, len(rings))
		}
		fence, err := newFence(id, f.Properties.Name, rings[0])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", where, err)
		}
		s.Fences = append(s.Fences, fence)
	}
	slices.SortFunc(s.Fences, func(a, b Fence) int { return strings.Compare(a.ID, b.ID) })
	return s, nil
}

func newFence(id, name string, ring [][]float64) (Fence, error) {
	if len(ring) < 4 {
		return Fence{}, fmt.Errorf("ring has %d positions, need at least 4", len(ring))
	}
	f := Fence{ID: id, Name: name, minLon: math.Inf(1), maxLon: math.Inf(-1), minLat: math.Inf(1), maxLat: math.Inf(-1)}
	for j, pos := range ring {
		if len(pos) != 2 {
			return Fence{}, fmt.Errorf("position %d: want [lon, lat]", j)
		}
		lon, lat := pos[0], pos[1]
		if math.IsNaN(lon) || math.IsNaN(lat) || lon < -180 || lon > 180 || lat < -90 || lat > 90 {
			return Fence{}, fmt.Errorf("position %d: [%v, %v] is not a valid [lon, lat]", j, lon, lat)
		}
		f.Ring = append(f.Ring, [2]float64{lon, lat})
		f.minLon, f.maxLon = min(f.minLon, lon), max(f.maxLon, lon)
		f.minLat, f.maxLat = min(f.minLat, lat), max(f.maxLat, lat)
	}
	if f.Ring[0] != f.Ring[len(f.Ring)-1] {
		return Fence{}, errors.New("ring is not closed (first position must equal last)")
	}
	f.Ring = f.Ring[:len(f.Ring)-1]
	return f, nil
}

// Contains reports whether the point is strictly inside the fence. Points on an edge or vertex are
// outside.
func (f *Fence) Contains(lat, lon float64) bool {
	// The bounding box rejects most points cheaply.
	if lon < f.minLon || lon > f.maxLon || lat < f.minLat || lat > f.maxLat {
		return false
	}
	inside := false
	n := len(f.Ring)
	for i, j := 0, n-1; i < n; j, i = i, i+1 {
		xi, yi := f.Ring[i][0], f.Ring[i][1]
		xj, yj := f.Ring[j][0], f.Ring[j][1]
		if onSegment(lon, lat, xi, yi, xj, yj) {
			return false
		}
		// Ray casting: count edges crossed by a ray from the point towards +x.
		if (yi > lat) != (yj > lat) && lon < (xj-xi)*(lat-yi)/(yj-yi)+xi {
			inside = !inside
		}
	}
	return inside
}

// onSegment reports whether (x, y) lies on the segment from (x1, y1) to (x2, y2).
func onSegment(x, y, x1, y1, x2, y2 float64) bool {
	const eps = 1e-12
	cross := (x2-x1)*(y-y1) - (y2-y1)*(x-x1)
	if math.Abs(cross) > eps {
		return false
	}
	return x >= min(x1, x2)-eps && x <= max(x1, x2)+eps && y >= min(y1, y2)-eps && y <= max(y1, y2)+eps
}

// Containing returns the IDs of every fence the point is inside, sorted.
func (s *Set) Containing(lat, lon float64) []string {
	var ids []string
	for i := range s.Fences {
		if s.Fences[i].Contains(lat, lon) {
			ids = append(ids, s.Fences[i].ID) // Fences are sorted by ID, so ids are too
		}
	}
	return ids
}

// Name returns a fence's name, or "" if the ID is unknown.
func (s *Set) Name(id string) string {
	for i := range s.Fences {
		if s.Fences[i].ID == id {
			return s.Fences[i].Name
		}
	}
	return ""
}

// Package mapapi serves the live map: the page, a snapshot-plus-stream WebSocket feed from Redis,
// recent alerts from Postgres, and the browser's freshness samples (ADR-0006).
package mapapi

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/Jason-Omondi/fleet-stream/internal/geofence"
	"github.com/Jason-Omondi/fleet-stream/internal/live"
	"github.com/Jason-Omondi/fleet-stream/internal/service"
)

//go:embed web
var webFiles embed.FS

// Server holds mapapi's HTTP handlers.
type Server struct {
	Hub            *Hub
	RDB            *redis.Client
	Pool           *pgxpool.Pool
	Fences         *geofence.Set
	OriginPatterns []string // extra allowed WebSocket origins; the page's own origin is always allowed
	Log            *slog.Logger
}

// Routes returns every endpoint, plus /metrics and /healthz.
func (s *Server) Routes() http.Handler {
	web, err := fs.Sub(webFiles, "web")
	if err != nil {
		panic(err) // a constant, valid path
	}
	mux := service.NewMux()
	mux.Handle("GET /", securityHeaders(http.FileServerFS(web)))
	mux.HandleFunc("GET /api/geofences", s.geofences)
	mux.HandleFunc("GET /api/vehicles", s.vehicles)
	mux.HandleFunc("GET /api/alerts", s.alerts)
	mux.HandleFunc("POST /api/freshness", s.freshness)
	mux.HandleFunc("GET /ws", s.ws)
	return mux
}

// securityHeaders allows only this origin, Leaflet from unpkg (SRI-pinned in the page) and OSM tiles.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; script-src 'self' https://unpkg.com; "+
			"style-src 'self' 'unsafe-inline' https://unpkg.com; img-src 'self' data: https://tile.openstreetmap.org; "+
			"connect-src 'self' ws://"+r.Host+" wss://"+r.Host+"; frame-ancestors 'none'; base-uri 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "strict-origin-when-cross-origin")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) geofences(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/geo+json")
	w.Write(s.Fences.GeoJSON)
}

// snapshot reads every vehicle's current position from Redis.
func (s *Server) snapshot(ctx context.Context) ([]live.Position, error) {
	all, err := s.RDB.HGetAll(ctx, live.PositionsHash).Result()
	if err != nil {
		return nil, err
	}
	out := make([]live.Position, 0, len(all))
	for id, js := range all {
		var p live.Position
		if err := json.Unmarshal([]byte(js), &p); err != nil {
			s.Log.Warn("bad position in redis", "vehicle", id, "err", err)
			continue
		}
		p.ID = id
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b live.Position) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

func (s *Server) vehicles(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	snap, err := s.snapshot(ctx)
	if err != nil {
		http.Error(w, "redis unavailable", http.StatusServiceUnavailable)
		return
	}
	service.WriteJSON(w, http.StatusOK, snap)
}

// alerts returns up to 100 recent alerts, newest first. ?since= is an RFC 3339 time (default: 1 h ago).
func (s *Server) alerts(w http.ResponseWriter, r *http.Request) {
	since := time.Now().Add(-time.Hour)
	if v := r.URL.Query().Get("since"); v != "" {
		t, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			http.Error(w, "since must be an RFC 3339 time", http.StatusBadRequest)
			return
		}
		since = t
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	rows, err := s.Pool.Query(ctx, `
		SELECT alert_id::text, vehicle_id, geofence_id, kind, lat, lon, recorded_at, published_at
		FROM geofence_alerts WHERE recorded_at >= $1 ORDER BY recorded_at DESC LIMIT 100`, since)
	if err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	alerts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (live.Alert, error) {
		var a live.Alert
		var recorded time.Time
		var published *time.Time
		if err := row.Scan(&a.AlertID, &a.VehicleID, &a.GeofenceID, &a.Kind, &a.Lat, &a.Lon, &recorded, &published); err != nil {
			return a, err
		}
		a.GeofenceName = s.Fences.Name(a.GeofenceID)
		a.RecordedAt = live.FormatTime(recorded)
		if published != nil {
			a.PublishedAt = live.FormatTime(*published)
		}
		return a, nil
	})
	if err != nil {
		http.Error(w, "database error", http.StatusInternalServerError)
		return
	}
	service.WriteJSON(w, http.StatusOK, alerts)
}

const (
	maxFreshnessBody    = 64 << 10
	maxFreshnessSamples = 5000
)

// freshness records the browser's samples (seconds from recorded_at to drawn), validated because they
// come from a browser.
func (s *Server) freshness(w http.ResponseWriter, r *http.Request) {
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != "application/json" {
		http.Error(w, "Content-Type must be application/json", http.StatusUnsupportedMediaType)
		return
	}
	var samples []float64
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxFreshnessBody)).Decode(&samples); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "body must be a JSON array of numbers", http.StatusBadRequest)
		return
	}
	if len(samples) > maxFreshnessSamples {
		http.Error(w, "too many samples", http.StatusBadRequest)
		return
	}
	for _, v := range samples {
		if math.IsNaN(v) || v < 0 || v > 600 {
			http.Error(w, "samples must be between 0 and 600 seconds", http.StatusBadRequest)
			return
		}
	}
	for _, v := range samples {
		mapFreshness.Observe(v)
	}
	w.WriteHeader(http.StatusNoContent)
}

// ws is the live feed: register with the hub, send the snapshot, then forward frames.
func (s *Server) ws(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: s.OriginPatterns})
	if err != nil {
		s.Log.Info("websocket rejected", "origin", r.Header.Get("Origin"), "err", err)
		return
	}
	defer conn.CloseNow()
	ctx := conn.CloseRead(r.Context()) // the browser sends nothing; ctx ends when it disconnects

	c := s.Hub.Register() // first, so nothing published during the snapshot is missed
	if c == nil {
		conn.Close(websocket.StatusGoingAway, "shutting down")
		return
	}
	defer s.Hub.Unregister(c)

	snapCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	snap, err := s.snapshot(snapCtx)
	cancel()
	if err != nil {
		conn.Close(websocket.StatusTryAgainLater, "redis unavailable")
		return
	}
	data, err := json.Marshal(struct {
		Type     string          `json:"type"`
		SentAt   string          `json:"sent_at"`
		Vehicles []live.Position `json:"vehicles"`
	}{"snapshot", live.FormatTime(time.Now()), snap})
	if err != nil || write(ctx, conn, data) != nil {
		return
	}

	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case frame, ok := <-c.send:
			if !ok { // dropped by the hub as too slow
				conn.Close(websocket.StatusTryAgainLater, "too slow; reconnect")
				return
			}
			if err := write(ctx, conn, frame); err != nil {
				return
			}
		case <-ping.C:
			pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := conn.Ping(pctx)
			cancel()
			if err != nil {
				return
			}
		}
	}
}

// write sends one frame with a deadline.
func write(ctx context.Context, conn *websocket.Conn, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, data)
}

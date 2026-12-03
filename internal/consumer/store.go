package consumer

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jason-Omondi/fleet-stream/internal/geofence"
	"github.com/Jason-Omondi/fleet-stream/internal/ping"
	"github.com/Jason-Omondi/fleet-stream/internal/vstate"
)

// StoredPing is a decoded ping and where it came from in the log.
type StoredPing struct {
	ping.Ping
	Partition int32
	Offset    int64
}

// WriteResult summarises one batch transaction.
type WriteResult struct {
	Inserted    []ping.Ping // pings that were new (not duplicates)
	Alerts      []vstate.Alert
	TripsClosed int
	Late        int // new pings older than the state, so not applied to it
}

// AlertRow is an outbox row to publish.
type AlertRow struct {
	AlertID    string
	VehicleID  string
	GeofenceID string
	Kind       string
	Lat, Lon   float64
	RecordedAt time.Time
}

// PGStore is the consumer's Postgres side.
type PGStore struct {
	Pool   *pgxpool.Pool
	Fences *geofence.Set
	Trips  vstate.Config
}

const insertPingsSQL = `
INSERT INTO pings (event_id, vehicle_id, recorded_at, lat, lon, speed_kph, heading, kafka_partition, kafka_offset)
SELECT * FROM unnest($1::text[]::uuid[], $2::text[], $3::timestamptz[], $4::float8[], $5::float8[],
                     $6::float8[], $7::float8[], $8::int4[], $9::int8[])
ON CONFLICT DO NOTHING
RETURNING event_id::text`

const stateColumns = `vehicle_id, last_recorded_at, last_lat, last_lon, inside_fences, stopped_since,
	trip_id::text, trip_started_at, trip_start_lat, trip_start_lon, trip_last_moving_at,
	trip_end_lat, trip_end_lon, trip_distance_m, trip_ping_count, trip_max_speed`

// Rows are locked in vehicle_id order, in the batch and in the sweeper, so the two can't deadlock.
const loadStatesSQL = `SELECT ` + stateColumns + ` FROM vehicle_state
WHERE vehicle_id = ANY($1) ORDER BY vehicle_id FOR UPDATE`

const upsertStateSQL = `
INSERT INTO vehicle_state (vehicle_id, last_recorded_at, last_lat, last_lon, inside_fences, stopped_since,
	trip_id, trip_started_at, trip_start_lat, trip_start_lon, trip_last_moving_at,
	trip_end_lat, trip_end_lon, trip_distance_m, trip_ping_count, trip_max_speed, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7::text::uuid, $8, $9, $10, $11, $12, $13, $14, $15, $16, now())
ON CONFLICT (vehicle_id) DO UPDATE SET
	last_recorded_at = EXCLUDED.last_recorded_at, last_lat = EXCLUDED.last_lat, last_lon = EXCLUDED.last_lon,
	inside_fences = EXCLUDED.inside_fences, stopped_since = EXCLUDED.stopped_since,
	trip_id = EXCLUDED.trip_id, trip_started_at = EXCLUDED.trip_started_at,
	trip_start_lat = EXCLUDED.trip_start_lat, trip_start_lon = EXCLUDED.trip_start_lon,
	trip_last_moving_at = EXCLUDED.trip_last_moving_at, trip_end_lat = EXCLUDED.trip_end_lat,
	trip_end_lon = EXCLUDED.trip_end_lon, trip_distance_m = EXCLUDED.trip_distance_m,
	trip_ping_count = EXCLUDED.trip_ping_count, trip_max_speed = EXCLUDED.trip_max_speed,
	updated_at = now()`

const insertAlertSQL = `
INSERT INTO geofence_alerts (alert_id, event_id, vehicle_id, geofence_id, kind, lat, lon, recorded_at)
VALUES ($1::text::uuid, $2::text::uuid, $3, $4, $5, $6, $7, $8)
ON CONFLICT DO NOTHING`

const upsertTripSQL = `
INSERT INTO trips (trip_id, vehicle_id, started_at, ended_at, start_lat, start_lon, end_lat, end_lon,
	distance_m, max_speed_kph, ping_count, updated_at)
VALUES ($1::text::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now())
ON CONFLICT (trip_id) DO UPDATE SET
	ended_at = EXCLUDED.ended_at, end_lat = EXCLUDED.end_lat, end_lon = EXCLUDED.end_lon,
	distance_m = EXCLUDED.distance_m, max_speed_kph = EXCLUDED.max_speed_kph,
	ping_count = EXCLUDED.ping_count, updated_at = now()`

// WriteBatch stores pings, vehicle state, alerts (the outbox) and trips in one transaction. Only newly
// inserted pings drive the state machine, so a replay evaluates nothing twice.
func (s *PGStore) WriteBatch(ctx context.Context, batch []StoredPing) (WriteResult, error) {
	var res WriteResult
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return res, err
	}
	defer tx.Rollback(context.Background()) // no-op after Commit

	newIDs, err := insertPings(ctx, tx, batch)
	if err != nil {
		return res, fmt.Errorf("insert pings: %w", err)
	}

	byVehicle := map[string][]ping.Ping{}
	for _, sp := range batch {
		if _, isNew := newIDs[sp.EventID.String()]; isNew {
			delete(newIDs, sp.EventID.String()) // a duplicate within the batch counts once
			byVehicle[sp.VehicleID] = append(byVehicle[sp.VehicleID], sp.Ping)
			res.Inserted = append(res.Inserted, sp.Ping)
		}
	}
	if len(byVehicle) == 0 {
		return res, tx.Commit(ctx)
	}

	vehicles := make([]string, 0, len(byVehicle))
	for v := range byVehicle {
		vehicles = append(vehicles, v)
	}
	states, err := loadStates(ctx, tx, loadStatesSQL, vehicles)
	if err != nil {
		return res, fmt.Errorf("load vehicle state: %w", err)
	}

	b := &pgx.Batch{}
	for vehicle, pings := range byVehicle {
		st, ok := states[vehicle]
		if !ok {
			st = &vstate.State{VehicleID: vehicle}
		}
		out := vstate.Apply(s.Trips, s.Fences, st, pings)
		res.Late += out.Late
		for _, a := range out.Alerts {
			b.Queue(insertAlertSQL, a.AlertID.String(), a.EventID.String(), a.VehicleID, a.GeofenceID, a.Kind, a.Lat, a.Lon, a.RecordedAt)
		}
		res.Alerts = append(res.Alerts, out.Alerts...)
		for _, tc := range out.Trips { // closes are queued before the next open trip
			queueTrip(b, tc)
			if !tc.EndedAt.IsZero() {
				res.TripsClosed++
			}
		}
		if out.Changed {
			queueState(b, st)
		}
	}
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return res, fmt.Errorf("write state, alerts and trips: %w", err)
	}
	return res, tx.Commit(ctx)
}

func insertPings(ctx context.Context, tx pgx.Tx, batch []StoredPing) (map[string]struct{}, error) {
	n := len(batch)
	ids, vehicles := make([]string, n), make([]string, n)
	recorded := make([]time.Time, n)
	lats, lons := make([]float64, n), make([]float64, n)
	speeds, headings := make([]*float64, n), make([]*float64, n)
	partitions, offsets := make([]int32, n), make([]int64, n)
	for i, sp := range batch {
		ids[i], vehicles[i], recorded[i] = sp.EventID.String(), sp.VehicleID, sp.RecordedAt
		lats[i], lons[i], speeds[i], headings[i] = sp.Lat, sp.Lon, sp.SpeedKPH, sp.Heading
		partitions[i], offsets[i] = sp.Partition, sp.Offset
	}
	rows, err := tx.Query(ctx, insertPingsSQL, ids, vehicles, recorded, lats, lons, speeds, headings, partitions, offsets)
	if err != nil {
		return nil, err
	}
	newIDs := map[string]struct{}{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		newIDs[id] = struct{}{}
	}
	return newIDs, rows.Err()
}

func loadStates(ctx context.Context, tx pgx.Tx, sql string, args ...any) (map[string]*vstate.State, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := map[string]*vstate.State{}
	for rows.Next() {
		st := &vstate.State{Known: true}
		var (
			stopped                            *time.Time
			tripID                             *string
			tripStarted, tripLastMoving        *time.Time
			startLat, startLon, endLat, endLon *float64
			distance, maxSpeed                 *float64
			pingCount                          *int32
		)
		if err := rows.Scan(&st.VehicleID, &st.LastRecordedAt, &st.LastLat, &st.LastLon, &st.InsideFences, &stopped,
			&tripID, &tripStarted, &startLat, &startLon, &tripLastMoving, &endLat, &endLon, &distance, &pingCount, &maxSpeed); err != nil {
			return nil, err
		}
		if stopped != nil {
			st.StoppedSince = *stopped
		}
		if tripID != nil {
			id, err := uuid.Parse(*tripID)
			if err != nil {
				return nil, err
			}
			st.Trip = &vstate.Trip{
				ID: id, StartedAt: *tripStarted, StartLat: *startLat, StartLon: *startLon,
				LastMovingAt: *tripLastMoving, EndLat: *endLat, EndLon: *endLon,
				DistanceM: *distance, PingCount: int(*pingCount), MaxSpeedKPH: *maxSpeed,
			}
		}
		states[st.VehicleID] = st
	}
	return states, rows.Err()
}

func queueState(b *pgx.Batch, st *vstate.State) {
	var stopped *time.Time
	if !st.StoppedSince.IsZero() {
		stopped = &st.StoppedSince
	}
	fences := st.InsideFences
	if fences == nil {
		fences = []string{}
	}
	var (
		tripID                             *string
		tripStarted, tripLastMoving        *time.Time
		startLat, startLon, endLat, endLon *float64
		distance, maxSpeed                 *float64
		pingCount                          *int32
	)
	if t := st.Trip; t != nil {
		id, count := t.ID.String(), int32(t.PingCount)
		tripID, tripStarted, tripLastMoving = &id, &t.StartedAt, &t.LastMovingAt
		startLat, startLon, endLat, endLon = &t.StartLat, &t.StartLon, &t.EndLat, &t.EndLon
		distance, maxSpeed, pingCount = &t.DistanceM, &t.MaxSpeedKPH, &count
	}
	b.Queue(upsertStateSQL, st.VehicleID, st.LastRecordedAt, st.LastLat, st.LastLon, fences, stopped,
		tripID, tripStarted, startLat, startLon, tripLastMoving, endLat, endLon, distance, pingCount, maxSpeed)
}

func queueTrip(b *pgx.Batch, tc vstate.TripChange) {
	var ended *time.Time
	if !tc.EndedAt.IsZero() {
		ended = &tc.EndedAt
	}
	t := tc.Trip
	b.Queue(upsertTripSQL, t.ID.String(), tc.VehicleID, t.StartedAt, ended, t.StartLat, t.StartLon,
		t.EndLat, t.EndLon, t.DistanceM, t.MaxSpeedKPH, t.PingCount)
}

// outboxBatch bounds how many alerts one outbox transaction publishes.
const outboxBatch = 500

// PublishOutbox publishes unpublished alerts and marks them published. SKIP LOCKED keeps consumers from
// publishing the same alert concurrently; a crash before the update republishes it (at-least-once,
// subscribers dedupe by alert_id).
func (s *PGStore) PublishOutbox(ctx context.Context, publish func(context.Context, []AlertRow) error) (int, error) {
	total := 0
	for {
		n, err := s.publishOutboxOnce(ctx, publish)
		total += n
		if err != nil || n < outboxBatch {
			return total, err
		}
	}
}

func (s *PGStore) publishOutboxOnce(ctx context.Context, publish func(context.Context, []AlertRow) error) (int, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(context.Background())

	rows, err := tx.Query(ctx, `
		SELECT alert_id::text, vehicle_id, geofence_id, kind, lat, lon, recorded_at
		FROM geofence_alerts WHERE published_at IS NULL
		ORDER BY created_at LIMIT $1 FOR UPDATE SKIP LOCKED`, outboxBatch)
	if err != nil {
		return 0, err
	}
	alerts, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (AlertRow, error) {
		var a AlertRow
		err := r.Scan(&a.AlertID, &a.VehicleID, &a.GeofenceID, &a.Kind, &a.Lat, &a.Lon, &a.RecordedAt)
		return a, err
	})
	if err != nil || len(alerts) == 0 {
		return 0, err
	}

	if err := publish(ctx, alerts); err != nil {
		return 0, fmt.Errorf("publish alerts: %w", err)
	}
	publishedAt := time.Now()
	ids := make([]string, len(alerts))
	for i, a := range alerts {
		ids[i] = a.AlertID
	}
	if _, err := tx.Exec(ctx, `UPDATE geofence_alerts SET published_at = $2 WHERE alert_id = ANY($1::text[]::uuid[])`, ids, publishedAt); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	for _, a := range alerts {
		alertLatency.WithLabelValues(a.Kind).Observe(publishedAt.Sub(a.RecordedAt).Seconds())
	}
	return len(alerts), nil
}

// sweeperLockKey is the advisory lock that lets one consumer sweep at a time.
const sweeperLockKey = 7_401_220_001

// SweepIdleTrips closes open trips whose vehicle has sent nothing since cutoff. It locks vehicle_state
// rows in the same order as WriteBatch and skips rows a batch holds.
func (s *PGStore) SweepIdleTrips(ctx context.Context, cutoff time.Time) (int, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(context.Background())

	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, sweeperLockKey).Scan(&locked); err != nil {
		return 0, err
	}
	if !locked {
		return 0, nil // another consumer is sweeping
	}

	states, err := loadStates(ctx, tx, `SELECT `+stateColumns+` FROM vehicle_state
		WHERE trip_id IS NOT NULL AND last_recorded_at < $1
		ORDER BY vehicle_id LIMIT 1000 FOR UPDATE SKIP LOCKED`, cutoff)
	if err != nil {
		return 0, err
	}
	b := &pgx.Batch{}
	closed := 0
	for _, st := range states {
		if tc := vstate.CloseIdle(s.Trips, st); tc != nil {
			queueTrip(b, *tc)
			closed++
		}
		queueState(b, st) // the trip columns are now null
	}
	if b.Len() > 0 {
		if err := tx.SendBatch(ctx, b).Close(); err != nil {
			return 0, err
		}
	}
	return closed, tx.Commit(ctx)
}

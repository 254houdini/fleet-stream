package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Jason-Omondi/fleet-stream/internal/geofence"
	"github.com/Jason-Omondi/fleet-stream/internal/live"
	"github.com/Jason-Omondi/fleet-stream/internal/ping"
)

// newerOnlyLua atomically stores and publishes a position only if it is newer than the stored one.
// KEYS: positions hash, timestamps hash. ARGV: vehicle id, recorded_at (Unix µs), position JSON,
// channel, message. Returns 1 if stored.
const newerOnlyLua = `
local cur = redis.call('HGET', KEYS[2], ARGV[1])
if cur and tonumber(cur) >= tonumber(ARGV[2]) then
  return 0
end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
redis.call('PUBLISH', ARGV[4], ARGV[5])
return 1
`

// Live writes positions and alerts to Redis.
type Live struct {
	RDB    *redis.Client
	Fences *geofence.Set
	script *redis.Script
}

// NewLive loads the script. A pipeline can't fall back from EVALSHA to EVAL, so NOSCRIPT is handled
// in UpdatePositions.
func NewLive(ctx context.Context, rdb *redis.Client, fences *geofence.Set) (*Live, error) {
	l := &Live{RDB: rdb, Fences: fences, script: redis.NewScript(newerOnlyLua)}
	if err := l.script.Load(ctx, rdb).Err(); err != nil {
		return nil, fmt.Errorf("load lua script: %w", err)
	}
	return l, nil
}

// UpdatePositions applies the newest ping per vehicle. The script makes it idempotent.
func (l *Live) UpdatePositions(ctx context.Context, pings []ping.Ping) (int, error) {
	newest := map[string]ping.Ping{}
	for _, p := range pings {
		if cur, ok := newest[p.VehicleID]; !ok || p.RecordedAt.After(cur.RecordedAt) {
			newest[p.VehicleID] = p
		}
	}
	if len(newest) == 0 {
		return 0, nil
	}

	updated, err := l.runPositions(ctx, newest)
	if err != nil && isNoScript(err) {
		// Redis restarted and lost its scripts: reload and rerun.
		if lerr := l.script.Load(ctx, l.RDB).Err(); lerr != nil {
			return 0, fmt.Errorf("reload lua script: %w", lerr)
		}
		updated, err = l.runPositions(ctx, newest)
	}
	return updated, err
}

func (l *Live) runPositions(ctx context.Context, newest map[string]ping.Ping) (int, error) {
	pipe := l.RDB.Pipeline()
	cmds := make([]*redis.Cmd, 0, len(newest))
	for id, p := range newest {
		pos := live.Position{Lat: p.Lat, Lon: p.Lon, SpeedKPH: p.SpeedKPH, Heading: p.Heading, RecordedAt: live.FormatTime(p.RecordedAt)}
		stored, err := json.Marshal(pos)
		if err != nil {
			return 0, err
		}
		pos.ID = id
		msg, err := json.Marshal(pos)
		if err != nil {
			return 0, err
		}
		cmds = append(cmds, l.script.EvalSha(ctx, pipe,
			[]string{live.PositionsHash, live.TimestampsHash},
			id, p.RecordedAt.UnixMicro(), stored, live.PositionsChannel, msg))
	}
	_, execErr := pipe.Exec(ctx)

	updated := 0
	for _, c := range cmds {
		if err := c.Err(); err != nil {
			return 0, err
		}
		if n, _ := c.Int(); n == 1 {
			updated++
		}
	}
	if execErr != nil {
		return 0, execErr
	}
	return updated, nil
}

func isNoScript(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT")
}

// PublishAlerts publishes outbox alerts on the alerts channel, in one pipeline.
func (l *Live) PublishAlerts(ctx context.Context, alerts []AlertRow) error {
	now := live.FormatTime(time.Now())
	pipe := l.RDB.Pipeline()
	for _, a := range alerts {
		msg, err := json.Marshal(live.Alert{
			AlertID: a.AlertID, VehicleID: a.VehicleID, GeofenceID: a.GeofenceID, GeofenceName: l.Fences.Name(a.GeofenceID),
			Kind: a.Kind, Lat: a.Lat, Lon: a.Lon, RecordedAt: live.FormatTime(a.RecordedAt), PublishedAt: now,
		})
		if err != nil {
			return err
		}
		pipe.Publish(ctx, live.AlertsChannel, msg)
	}
	_, err := pipe.Exec(ctx)
	return err
}

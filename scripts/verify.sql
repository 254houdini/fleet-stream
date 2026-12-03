-- Zero-loss and correctness checks for one run. Needs consumer lag 0 and the simulator's ack log at
-- /tmp/acks.txt in the TimescaleDB container. Exits non-zero if any check fails.
\set ON_ERROR_STOP on
\pset footer off

CREATE TEMP TABLE acks (event_id uuid);
\copy acks FROM '/tmp/acks.txt'

\echo '--- run'
SELECT (SELECT count(*) FROM acks) AS acked,
       (SELECT count(*) FROM pings) AS rows,
       (SELECT count(*) FROM geofence_alerts) AS alerts,
       (SELECT count(*) FROM trips) AS trips,
       (SELECT count(*) FROM trips WHERE ended_at IS NULL) AS open_trips;

-- Every check must be 0.
CREATE TEMP TABLE checks AS
SELECT 'acked but not stored' AS "check",
       (SELECT count(*) FROM acks a WHERE NOT EXISTS (SELECT 1 FROM pings p WHERE p.event_id = a.event_id)) AS failures
UNION ALL
SELECT 'duplicate rows', (SELECT count(*) - count(DISTINCT event_id) FROM pings)
UNION ALL
SELECT 'repeated alert transitions', (
    SELECT count(*) FROM (
        SELECT kind, lag(kind) OVER (PARTITION BY vehicle_id, geofence_id ORDER BY recorded_at, kind) AS prev
        FROM geofence_alerts) s
    WHERE kind = prev)
UNION ALL
SELECT 'unpublished alerts', (SELECT count(*) FROM geofence_alerts WHERE published_at IS NULL)
UNION ALL
SELECT 'overlapping trips', (
    SELECT count(*) FROM trips a JOIN trips b ON a.vehicle_id = b.vehicle_id AND a.trip_id < b.trip_id
     AND a.started_at < coalesce(b.ended_at, 'infinity') AND b.started_at < coalesce(a.ended_at, 'infinity'));

\echo '--- checks (all must be 0)'
SELECT * FROM checks;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM checks WHERE failures <> 0) THEN
        RAISE EXCEPTION 'verification failed: %',
            (SELECT string_agg("check" || '=' || failures, ', ') FROM checks WHERE failures <> 0);
    END IF;
END $$;
\echo 'verification passed'

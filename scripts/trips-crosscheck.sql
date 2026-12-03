-- Trips cross-check: recompute trips from raw pings with a gaps-and-islands query and compare them
-- with the trips table, for a sample of vehicles.
--   docker exec -i fleet-stream-timescaledb-1 psql -U fleet -d fleet -X < scripts/trips-crosscheck.sql
--
-- The rules, as in ADR-0005: moving = speed_kph > 5; consecutive moving pings less than 3 minutes apart
-- belong to the same trip; trips need >= 2 moving pings and >= 100 m. Distance is the haversine sum from
-- each moving ping's previous ping, excluding the trip's first ping.
--
-- Expected differences: a ping the consumer skipped as late (a retried batch that arrived after a newer
-- one) is in the raw table but not in the trip, and the raw query can't tell an open trip from a closed one.
\pset footer off

CREATE TEMP TABLE sample AS
SELECT vehicle_id FROM vehicle_state WHERE vehicle_id LIKE 'veh-%' ORDER BY md5(vehicle_id) LIMIT 25;

CREATE TEMP TABLE raw_trips AS
WITH p AS (
    SELECT vehicle_id, event_id, recorded_at, lat, lon, speed_kph,
           lag(lat) OVER w AS plat, lag(lon) OVER w AS plon
    FROM pings JOIN sample USING (vehicle_id)
    WINDOW w AS (PARTITION BY vehicle_id ORDER BY recorded_at, event_id)
), m AS (
    SELECT *, recorded_at - lag(recorded_at) OVER (PARTITION BY vehicle_id ORDER BY recorded_at, event_id) AS gap
    FROM p WHERE speed_kph > 5
), islands AS (
    SELECT *, sum(CASE WHEN gap IS NULL OR gap >= interval '3 minutes' THEN 1 ELSE 0 END)
                  OVER (PARTITION BY vehicle_id ORDER BY recorded_at, event_id) AS island
    FROM m
), numbered AS (
    SELECT *, row_number() OVER (PARTITION BY vehicle_id, island ORDER BY recorded_at, event_id) AS n
    FROM islands
)
SELECT vehicle_id, island, min(recorded_at) AS started_at, max(recorded_at) AS last_moving_at, count(*) AS ping_count,
       sum(CASE WHEN n = 1 OR plat IS NULL THEN 0 ELSE
           2 * 6371008.8 * asin(least(1, sqrt(sin(radians(lat - plat) / 2) ^ 2 +
               cos(radians(plat)) * cos(radians(lat)) * sin(radians(lon - plon) / 2) ^ 2))) END) AS distance_m
FROM numbered
GROUP BY vehicle_id, island
HAVING count(*) >= 2;

\echo '--- trips per source, and how many match on (vehicle, started_at)'
SELECT
    (SELECT count(*) FROM raw_trips WHERE distance_m >= 100) AS raw_trips,
    (SELECT count(*) FROM trips JOIN sample USING (vehicle_id)) AS table_trips,
    (SELECT count(*) FROM raw_trips r JOIN trips t ON t.vehicle_id = r.vehicle_id AND t.started_at = r.started_at
      WHERE r.distance_m >= 100) AS matched;

\echo '--- matched trips: largest differences in ping count, end time and distance'
SELECT max(abs(t.ping_count - r.ping_count)) AS max_ping_count_diff,
       max(abs(extract(epoch FROM coalesce(t.ended_at, t.updated_at) - r.last_moving_at))) FILTER (WHERE t.ended_at IS NOT NULL) AS max_end_diff_s,
       round((max(abs(t.distance_m - r.distance_m) / greatest(r.distance_m, 1)) * 100)::numeric, 3) AS max_distance_diff_pct
FROM raw_trips r JOIN trips t ON t.vehicle_id = r.vehicle_id AND t.started_at = r.started_at
WHERE r.distance_m >= 100;

\echo '--- unmatched trips (first 10 of each side)'
(SELECT 'only in raw pings' AS side, r.vehicle_id, r.started_at, r.ping_count, round(r.distance_m::numeric) AS distance_m
 FROM raw_trips r LEFT JOIN trips t ON t.vehicle_id = r.vehicle_id AND t.started_at = r.started_at
 WHERE t.trip_id IS NULL AND r.distance_m >= 100 LIMIT 10)
UNION ALL
(SELECT 'only in trips table', t.vehicle_id, t.started_at, t.ping_count, round(t.distance_m)
 FROM trips t JOIN sample USING (vehicle_id) LEFT JOIN raw_trips r ON t.vehicle_id = r.vehicle_id AND t.started_at = r.started_at
 WHERE r.vehicle_id IS NULL LIMIT 10);

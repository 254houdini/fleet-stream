-- Live vehicle state, geofence alerts and trips (ADR-0004, ADR-0005).
-- All three are written in the same transaction as the pings that change them.

-- One row per vehicle: what the consumer knows after the newest ping it has applied.
CREATE TABLE vehicle_state (
    vehicle_id          text             PRIMARY KEY,
    last_recorded_at    timestamptz      NOT NULL, -- newest applied ping; older pings don't change state
    last_lat            double precision NOT NULL,
    last_lon            double precision NOT NULL,
    inside_fences       text[]           NOT NULL DEFAULT '{}', -- sorted geofence ids
    stopped_since       timestamptz,                            -- null while moving

    -- The open trip, if any (all null when there is none).
    trip_id             uuid,
    trip_started_at     timestamptz,
    trip_start_lat      double precision,
    trip_start_lon      double precision,
    trip_last_moving_at timestamptz,
    trip_end_lat        double precision, -- position of the last moving ping
    trip_end_lon        double precision,
    trip_distance_m     double precision,
    trip_ping_count     integer,
    trip_max_speed      double precision,

    updated_at          timestamptz      NOT NULL DEFAULT now()
);

-- The sweeper looks for open trips whose vehicle has gone quiet.
CREATE INDEX vehicle_state_open_trip_idx ON vehicle_state (last_recorded_at) WHERE trip_id IS NOT NULL;

-- Geofence enter/exit alerts, and the transactional outbox for publishing them (published_at).
CREATE TABLE geofence_alerts (
    alert_id     uuid             PRIMARY KEY, -- UUIDv5 of (event_id, geofence_id, kind): same alert, same id
    event_id     uuid             NOT NULL,    -- the ping that caused it
    vehicle_id   text             NOT NULL,
    geofence_id  text             NOT NULL,
    kind         text             NOT NULL CHECK (kind IN ('enter', 'exit')),
    lat          double precision NOT NULL,
    lon          double precision NOT NULL,
    recorded_at  timestamptz      NOT NULL, -- the ping's time
    created_at   timestamptz      NOT NULL DEFAULT now(),
    published_at timestamptz,               -- null until published to Redis

    CONSTRAINT geofence_alerts_once UNIQUE (event_id, geofence_id, kind)
);

CREATE INDEX geofence_alerts_unpublished_idx ON geofence_alerts (created_at) WHERE published_at IS NULL;
CREATE INDEX geofence_alerts_recorded_at_idx ON geofence_alerts (recorded_at DESC);
CREATE INDEX geofence_alerts_vehicle_fence_idx ON geofence_alerts (vehicle_id, geofence_id, recorded_at);

-- Trips. A trip is written once it qualifies (>= 2 pings and >= the minimum distance), upserted while
-- open, and closed by setting ended_at.
CREATE TABLE trips (
    trip_id       uuid             PRIMARY KEY, -- event_id of the ping that started it
    vehicle_id    text             NOT NULL,
    started_at    timestamptz      NOT NULL,
    ended_at      timestamptz,                  -- null while open
    start_lat     double precision NOT NULL,
    start_lon     double precision NOT NULL,
    end_lat       double precision NOT NULL,
    end_lon       double precision NOT NULL,
    distance_m    double precision NOT NULL,
    max_speed_kph double precision NOT NULL,
    ping_count    integer          NOT NULL,
    updated_at    timestamptz      NOT NULL DEFAULT now()
);

CREATE INDEX trips_vehicle_started_idx ON trips (vehicle_id, started_at DESC);
-- At most one open trip per vehicle, enforced by the database, not just by the code.
CREATE UNIQUE INDEX trips_one_open_per_vehicle ON trips (vehicle_id) WHERE ended_at IS NULL;

-- Ping history. Runs once, on an empty data volume (docker-entrypoint-initdb.d).
-- To apply a change: docker compose down -v && docker compose up -d --wait

CREATE TABLE pings (
    event_id        uuid             NOT NULL, -- dedupe key (ADR-0002)
    vehicle_id      text             NOT NULL,
    recorded_at     timestamptz      NOT NULL, -- device time; the hypertable's time column
    lat             double precision NOT NULL,
    lon             double precision NOT NULL,
    speed_kph       double precision,
    heading         double precision,
    stored_at       timestamptz      NOT NULL DEFAULT now(), -- consumer write time (transaction start)
    kafka_partition integer          NOT NULL,
    kafka_offset    bigint           NOT NULL,

    -- Every unique index on a hypertable must include the time column. A retried ping carries the same
    -- event_id and recorded_at, so this still catches every retry (ADR-0002).
    CONSTRAINT pings_event_id_recorded_at_key UNIQUE (event_id, recorded_at)
);

-- 1-hour chunks: load tests run for minutes, and a day at 10k/sec (864M rows) wouldn't fit on a laptop.
-- No default index on recorded_at: chunk exclusion already narrows time-range queries, and every index
-- slows inserts. The unique constraint and the vehicle index below are the only ones.
SELECT create_hypertable('pings', by_range('recorded_at', INTERVAL '1 hour'), create_default_indexes => false);

-- "History of vehicle X, newest first", and the trips cross-check.
CREATE INDEX pings_vehicle_id_recorded_at_idx ON pings (vehicle_id, recorded_at DESC);

-- Drop chunks older than 2 days, so a forgotten simulator can't fill the disk.
SELECT add_retention_policy('pings', drop_after => INTERVAL '2 days');

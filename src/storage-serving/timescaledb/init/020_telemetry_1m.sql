-- STO-01: telemetry_1m, the 1-minute history behind the history question
-- (heart rate over a run, by activity and by device).
-- A continuous aggregate: TimescaleDB keeps it up to date from telemetry.
-- materialized_only = false: minutes not yet refreshed are computed live,
-- so the history panel never lags behind the latest data.

CREATE MATERIALIZED VIEW telemetry_1m
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket(INTERVAL '1 minute', ts) AS bucket,
       run_id,
       device_id,
       activity,
       avg(heart_rate_bpm) AS avg_heart_rate_bpm,
       min(heart_rate_bpm) AS min_heart_rate_bpm,
       max(heart_rate_bpm) AS max_heart_rate_bpm,
       count(*)            AS samples           -- bigint (contract v0 says integer; see PR)
FROM telemetry
GROUP BY bucket, run_id, device_id, activity
WITH NO DATA;

-- Refresh every minute. Each refresh looks back 10 minutes, so late events and
-- quick replays land in the right minute (PRC-08 suggestion, to confirm with Processing).
-- For anything later, the run-end job runs one full refresh over the run's range:
--   CALL refresh_continuous_aggregate('telemetry_1m', <run start>, <run end>);
-- The look-back must stay well under telemetry's 7-day retention, or a refresh
-- over dropped raw data would wipe history rows.
SELECT add_continuous_aggregate_policy('telemetry_1m',
    start_offset      => INTERVAL '10 minutes',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute');

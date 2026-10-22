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
       count(*)::integer   AS samples
FROM telemetry
GROUP BY bucket, run_id, device_id, activity
WITH NO DATA;

-- Refresh every minute. Each refresh looks back 1 day, so late events and DLQ
-- replays, which can come long after their minute (ADR-0009), land in the right
-- minute (agreed Oct 19, #44). For anything older, the run-end job can run one full
-- refresh over the run's range:
--   CALL refresh_continuous_aggregate('telemetry_1m', <run start>, <run end>);
-- The look-back must stay well under telemetry's 7-day retention, or a refresh
-- over dropped raw data would wipe history rows.
SELECT add_continuous_aggregate_policy('telemetry_1m',
    start_offset      => INTERVAL '1 day',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute');

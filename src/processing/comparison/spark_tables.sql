-- REL-05 / PRC-06: the Spark side of the engine comparison, stored as the pipeline
-- stores Flink's output (proposal on #20). spark_slice.py runs this file on start, so
-- it is safe to run again. It is not part of the init SQL or the database contract:
-- the pipeline's tables are not touched, and `make comparison-drop` removes these.
--
-- telemetry_spark has telemetry's columns, key and indexes, without is_late (the
-- slice sets no quality flags), so the write costs the same on both sides.
-- telemetry_spark_1m has telemetry_1m's definition and refresh policy. After reading a
-- backlog, refresh both aggregates over the run before comparing them: a minute the
-- policy refreshed while it was half-stored stays stale until the next refresh.

CREATE TABLE IF NOT EXISTS telemetry_spark (
    source_id         text             NOT NULL,
    run_id            text             NOT NULL,
    device_id         text             NOT NULL,
    seq               integer          NOT NULL,
    ts                timestamptz      NOT NULL,   -- event time
    heart_rate_bpm    double precision NOT NULL,
    spo2_pct          double precision NOT NULL,
    steps_cumulative  integer          NOT NULL,
    skin_temp_c       double precision NOT NULL,
    battery_pct       double precision NOT NULL,
    activity          text             NOT NULL,
    origin            text             NOT NULL,
    ingested_at       timestamptz      NOT NULL,
    validated_at      timestamptz      NOT NULL,
    stored_at         timestamptz      NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT telemetry_spark_identity UNIQUE (source_id, run_id, device_id, seq, ts)
);
SELECT create_hypertable('telemetry_spark', by_range('ts', INTERVAL '1 hour'), if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS telemetry_spark_device_ts_idx ON telemetry_spark (device_id, ts DESC);
CREATE INDEX IF NOT EXISTS telemetry_spark_run_idx       ON telemetry_spark (run_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS telemetry_spark_1m
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket(INTERVAL '1 minute', ts) AS bucket,
       run_id,
       device_id,
       activity,
       avg(heart_rate_bpm) AS avg_heart_rate_bpm,
       min(heart_rate_bpm) AS min_heart_rate_bpm,
       max(heart_rate_bpm) AS max_heart_rate_bpm,
       count(*)::integer   AS samples
FROM telemetry_spark
GROUP BY bucket, run_id, device_id, activity
WITH NO DATA;

SELECT add_continuous_aggregate_policy('telemetry_spark_1m',
    start_offset      => INTERVAL '1 day',
    end_offset        => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists     => TRUE);

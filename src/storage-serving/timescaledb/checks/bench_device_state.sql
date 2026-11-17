-- STO-06 (#27): the live view's latest-state query on device_state, against a naive
-- scan of telemetry that finds each device's newest row (ADR-0003's planned measurement).
-- Both queries return one row per device with its latest reading: the same rows while
-- telemetry holds one source (device_state is keyed on source_id and device_id).
-- Each runs :runs times after 5 warm-up runs, timed inside the database with
-- clock_timestamp(), so no client, network or Grafana time is included. Read-only:
-- it writes only to a temporary table.
--
-- Run it on a stack that has been running (telemetry should hold a realistic amount):
--   docker exec -i pulse-timescaledb psql -U pulse -d pulse -v runs=50 \
--     < src/storage-serving/timescaledb/checks/bench_device_state.sql
\set ON_ERROR_STOP on
\if :{?runs}
\else
  \set runs 50
\endif

\echo 'Table sizes at the time of the run'
SELECT (SELECT count(*) FROM telemetry)                          AS telemetry_rows,
       (SELECT count(DISTINCT device_id) FROM telemetry)          AS telemetry_devices,
       (SELECT count(*) FROM device_state)                       AS device_state_rows,
       pg_size_pretty(hypertable_size('telemetry'))              AS telemetry_size;

CREATE TEMP TABLE bench (query text, ms double precision);

SET bench.runs = :runs;
DO $$
DECLARE
    runs int := current_setting('bench.runs')::int;
    t0   timestamptz;
    -- The live view's "Devices now" query (dashboards contract)
    q_state text := 'SELECT device_id, heart_rate_bpm, spo2_pct, skin_temp_c, steps_cumulative,
                            battery_pct, activity, ts, now() - last_seen_at
                     FROM device_state ORDER BY device_id';
    -- The naive alternative: each device's newest row, straight from telemetry
    q_scan  text := 'SELECT DISTINCT ON (device_id) device_id, heart_rate_bpm, spo2_pct, skin_temp_c,
                            steps_cumulative, battery_pct, activity, ts
                     FROM telemetry ORDER BY device_id, ts DESC';
BEGIN
    FOR i IN 1..5 LOOP
        EXECUTE q_state;
        EXECUTE q_scan;
    END LOOP;
    FOR i IN 1..runs LOOP
        t0 := clock_timestamp();
        EXECUTE q_state;
        INSERT INTO bench VALUES ('device_state', extract(epoch FROM clock_timestamp() - t0) * 1000);
        t0 := clock_timestamp();
        EXECUTE q_scan;
        INSERT INTO bench VALUES ('naive scan of telemetry', extract(epoch FROM clock_timestamp() - t0) * 1000);
    END LOOP;
END $$;

\echo 'Latency per query (ms)'
SELECT query,
       count(*)                                                          AS runs,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY ms)::numeric, 2) AS p50_ms,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)::numeric, 2) AS p95_ms,
       round(max(ms)::numeric, 2)                                        AS max_ms
FROM bench GROUP BY query ORDER BY p50_ms;

\echo 'Plan of the naive scan (one run)'
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY ON)
SELECT DISTINCT ON (device_id) device_id, heart_rate_bpm, spo2_pct, skin_temp_c,
       steps_cumulative, battery_pct, activity, ts
FROM telemetry ORDER BY device_id, ts DESC;

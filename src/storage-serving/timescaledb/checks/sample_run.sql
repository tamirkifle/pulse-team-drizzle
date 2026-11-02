-- History panel (#25) check without Flink: 30 minutes of 1 Hz telemetry for three
-- sample devices in run 'sample-run', under source_id 'sample' (never mixed with emu-1).
-- Each device cycles rest -> walk -> run -> walk every 5 minutes, so heart rate moves.
-- telemetry_1m picks the rows up on its own (real-time aggregation).
-- Run it once. ts comes from now(), so a second run adds a second copy instead of
-- hitting the unique key: run the DELETE below first. Remove the rows with:
--   DELETE FROM telemetry WHERE source_id = 'sample';
-- Run: docker exec -i pulse-timescaledb psql -U pulse -d pulse < src/storage-serving/timescaledb/checks/sample_run.sql
\set ON_ERROR_STOP on

INSERT INTO telemetry (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct,
                       steps_cumulative, skin_temp_c, battery_pct, activity, is_late,
                       origin, ingested_at, validated_at)
WITH base AS (
    SELECT d, s,
           date_trunc('second', now()) - (1801 - s) * INTERVAL '1 second' AS ts,
           CASE ((s / 300) + d) % 4 WHEN 0 THEN 'rest' WHEN 1 THEN 'walk' WHEN 2 THEN 'run' ELSE 'walk' END AS activity
    FROM generate_series(1, 3) d, generate_series(1, 1800) s
)
SELECT 'sample', 'sample-run', format('pulse-dev-9%s', lpad(d::text, 2, '0')), s, ts,
       round((CASE activity WHEN 'rest' THEN 70 WHEN 'walk' THEN 106 ELSE 144 END + d * 2 + random() * 6)::numeric, 1),
       round((96.5 + random() * 2.5)::numeric, 1),
       (1000 * d + sum(CASE activity WHEN 'rest' THEN 0 WHEN 'walk' THEN 2 ELSE 3 END) OVER (PARTITION BY d ORDER BY s))::int,
       round((CASE activity WHEN 'rest' THEN 35.2 WHEN 'walk' THEN 35.5 ELSE 36.0 END + random() * 0.3)::numeric, 1),
       round((95 - d * 3 - s * 0.002)::numeric, 1),
       activity, false, 'live',
       ts + INTERVAL '5 milliseconds', ts + INTERVAL '20 milliseconds'
FROM base
ON CONFLICT ON CONSTRAINT telemetry_identity DO NOTHING;

-- telemetry_1m has one row per minute, device and activity
SELECT count(*) AS rows, count(DISTINCT bucket) AS minutes, count(DISTINCT device_id) AS devices
FROM telemetry_1m WHERE run_id = 'sample-run';

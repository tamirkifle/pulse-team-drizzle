-- Live view (#24) check without Flink: writes five sample devices into device_state
-- under source_id 'sample', so they never mix with real ones (emu-1).
-- Four are active (seen now); pulse-dev-905 was last seen 30 s ago, so it shows silent.
-- Run it again to keep the active ones fresh. Remove the rows with:
--   DELETE FROM device_state WHERE source_id = 'sample';
-- Run: docker exec -i pulse-timescaledb psql -U pulse -d pulse < src/storage-serving/timescaledb/checks/sample_device_state.sql
\set ON_ERROR_STOP on

INSERT INTO device_state AS d (source_id, device_id, run_id, seq, ts, heart_rate_bpm, spo2_pct,
                               steps_cumulative, skin_temp_c, battery_pct, activity, last_seen_at)
VALUES ('sample', 'pulse-dev-901', 'sample-run', 120, clock_timestamp() - INTERVAL '1 second',   72, 98.1, 1200, 35.2, 91, 'rest', clock_timestamp()),
       ('sample', 'pulse-dev-902', 'sample-run', 120, clock_timestamp() - INTERVAL '1 second',  108, 97.4, 5400, 35.6, 84, 'walk', clock_timestamp()),
       ('sample', 'pulse-dev-903', 'sample-run', 120, clock_timestamp() - INTERVAL '2 seconds', 146, 96.2, 9100, 36.1, 77, 'run',  clock_timestamp()),
       ('sample', 'pulse-dev-904', 'sample-run', 120, clock_timestamp() - INTERVAL '1 second',   80, 98.8, 2300, 35.3, 66, 'rest', clock_timestamp()),
       ('sample', 'pulse-dev-905', 'sample-run', 90,  clock_timestamp() - INTERVAL '31 seconds', 99, 97.0, 4100, 35.5, 58, 'walk', clock_timestamp() - INTERVAL '30 seconds')
ON CONFLICT (source_id, device_id) DO UPDATE SET
    run_id = EXCLUDED.run_id, seq = EXCLUDED.seq, ts = EXCLUDED.ts,
    heart_rate_bpm = EXCLUDED.heart_rate_bpm, spo2_pct = EXCLUDED.spo2_pct,
    steps_cumulative = EXCLUDED.steps_cumulative, skin_temp_c = EXCLUDED.skin_temp_c,
    battery_pct = EXCLUDED.battery_pct, activity = EXCLUDED.activity,
    last_seen_at = EXCLUDED.last_seen_at;

SELECT device_id,
       CASE WHEN now() - last_seen_at > INTERVAL '5 seconds' THEN 'silent' ELSE 'active' END AS status
FROM device_state WHERE source_id = 'sample' ORDER BY device_id;

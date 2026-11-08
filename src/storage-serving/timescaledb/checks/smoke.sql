-- STO-01 smoke check: inserts a few sample rows, runs the contract's example
-- queries and the two write guards, then ROLLS BACK. It leaves no data behind.
-- Run: psql -U pulse -d pulse -f smoke.sql
\set ON_ERROR_STOP on
\set run_id 'smoke-run'

BEGIN;

INSERT INTO telemetry (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct,
                       steps_cumulative, skin_temp_c, battery_pct, activity, is_late,
                       origin, ingested_at, validated_at)
VALUES ('emu-1', :'run_id', 'pulse-dev-001', 1, now() - INTERVAL '90 seconds',  72, 98, 100, 35.2, 90, 'rest', false, 'live', now(), now()),
       ('emu-1', :'run_id', 'pulse-dev-001', 2, now() - INTERVAL '30 seconds', 110, 97, 140, 35.5, 90, 'walk', false, 'live', now(), now()),
       ('emu-1', :'run_id', 'pulse-dev-002', 1, now() - INTERVAL '60 seconds', 140, 96, 500, 36.0, 80, 'run',  false, 'live', now(), now());

\echo '1. A replayed event must not create a second row (expect: t)'
INSERT INTO telemetry (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct,
                       steps_cumulative, skin_temp_c, battery_pct, activity, is_late,
                       origin, ingested_at, validated_at)
VALUES ('emu-1', :'run_id', 'pulse-dev-001', 1, now() - INTERVAL '90 seconds', 72, 98, 100, 35.2, 90, 'rest', false, 'dlq_replay', now(), now())
ON CONFLICT ON CONSTRAINT telemetry_identity DO NOTHING;
SELECT count(*) = 3 AS no_duplicate_rows FROM telemetry WHERE run_id = :'run_id';

\echo '2. A late event must not overwrite newer device state (expect: t)'
INSERT INTO device_state AS d (source_id, device_id, run_id, seq, ts, heart_rate_bpm, spo2_pct,
                               steps_cumulative, skin_temp_c, battery_pct, activity)
VALUES ('emu-1', 'pulse-dev-001', :'run_id', 2, now() - INTERVAL '30 seconds', 110, 97, 140, 35.5, 90, 'walk')
ON CONFLICT (source_id, device_id) DO UPDATE SET
    run_id = EXCLUDED.run_id, seq = EXCLUDED.seq, ts = EXCLUDED.ts,
    heart_rate_bpm = EXCLUDED.heart_rate_bpm, spo2_pct = EXCLUDED.spo2_pct,
    steps_cumulative = EXCLUDED.steps_cumulative, skin_temp_c = EXCLUDED.skin_temp_c,
    battery_pct = EXCLUDED.battery_pct, activity = EXCLUDED.activity,
    last_seen_at = clock_timestamp()
WHERE EXCLUDED.ts > d.ts;
INSERT INTO device_state AS d (source_id, device_id, run_id, seq, ts, heart_rate_bpm, spo2_pct,
                               steps_cumulative, skin_temp_c, battery_pct, activity)
VALUES ('emu-1', 'pulse-dev-001', :'run_id', 1, now() - INTERVAL '90 seconds', 72, 98, 100, 35.2, 90, 'rest')
ON CONFLICT (source_id, device_id) DO UPDATE SET
    run_id = EXCLUDED.run_id, seq = EXCLUDED.seq, ts = EXCLUDED.ts,
    heart_rate_bpm = EXCLUDED.heart_rate_bpm, spo2_pct = EXCLUDED.spo2_pct,
    steps_cumulative = EXCLUDED.steps_cumulative, skin_temp_c = EXCLUDED.skin_temp_c,
    battery_pct = EXCLUDED.battery_pct, activity = EXCLUDED.activity,
    last_seen_at = clock_timestamp()
WHERE EXCLUDED.ts > d.ts;
SELECT seq = 2 AS late_event_ignored FROM device_state WHERE device_id = 'pulse-dev-001';

INSERT INTO dlq_events (dlq_id, source_id, run_id, device_id, seq, reason_code, rule, detail,
                        raw_line, raw_line_b64, origin, contract_version, connection_id,
                        line_no, ingested_at, validated_at)
VALUES ('dlq-smoke-1', 'emu-1', :'run_id', NULL, NULL, 'malformed_json', 'parse', '{}',
        '{"device_id": "pulse-dev-00', 'eyJkZXZpY2VfaWQiOiAicHVsc2UtZGV2LTAw', 'live', 'v1', 'conn-1', 7, now(), now());

INSERT INTO reconciliation (source_id, run_id, device_id, seq, outcome)
VALUES ('emu-1', :'run_id', 'pulse-dev-001', 1, 'O1_stored');

\echo '3. Contract query: live view (expect 1 row, seq 2)'
SELECT device_id, heart_rate_bpm, spo2_pct, skin_temp_c, steps_cumulative, battery_pct, activity,
       ts, now() - last_seen_at AS since_last_seen
FROM device_state
ORDER BY device_id;

\echo '4. Contract query: history (expect rows for both devices)'
SELECT bucket, device_id, activity, avg_heart_rate_bpm
FROM telemetry_1m
WHERE run_id = :'run_id'
ORDER BY bucket;

\echo '5. Contract query: unaccounted events (expect 0)'
SELECT count(*) FROM reconciliation
WHERE run_id = :'run_id' AND outcome IN ('unexplained', 'pipeline_loss');

\echo '6. Contract query: DLQ by reason (expect malformed_json 1)'
SELECT reason_code, count(*) FROM dlq_events WHERE run_id = :'run_id' AND replay_of IS NULL
GROUP BY reason_code;

ROLLBACK;
\echo 'Smoke check finished; sample rows rolled back.'

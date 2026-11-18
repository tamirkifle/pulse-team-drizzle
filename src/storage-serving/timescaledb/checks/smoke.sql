-- STO-01 smoke check: inserts a few sample rows, runs the contract's example
-- queries and the two write guards, then ROLLS BACK. It leaves no data behind.
-- Its rows use a source of their own, source_id 'smoke', so they never mix with a
-- running pipeline's rows (emu-1) or with rows the sample_*.sql checks keep ('sample'). Every check stops the script with an error if
-- it fails: a passing run ends with "Smoke check passed" and exit code 0.
-- Run: docker exec -i pulse-timescaledb psql -U pulse -d pulse < src/storage-serving/timescaledb/checks/smoke.sql
\set ON_ERROR_STOP on
\set src 'smoke'
\set run_id 'smoke-run'

BEGIN;

INSERT INTO telemetry (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct,
                       steps_cumulative, skin_temp_c, battery_pct, activity, is_late,
                       origin, ingested_at, validated_at)
VALUES (:'src', :'run_id', 'pulse-dev-901', 1, now() - INTERVAL '90 seconds',  72, 98, 100, 35.2, 90, 'rest', false, 'live', now(), now()),
       (:'src', :'run_id', 'pulse-dev-901', 2, now() - INTERVAL '30 seconds', 110, 97, 140, 35.5, 90, 'walk', false, 'live', now(), now()),
       (:'src', :'run_id', 'pulse-dev-902', 1, now() - INTERVAL '60 seconds', 140, 96, 500, 36.0, 80, 'run',  false, 'live', now(), now());

\echo '1. A replayed event must not create a second row'
INSERT INTO telemetry (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct,
                       steps_cumulative, skin_temp_c, battery_pct, activity, is_late,
                       origin, ingested_at, validated_at)
SELECT source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct, steps_cumulative,
       skin_temp_c, battery_pct, activity, is_late, 'dlq_replay', now(), now()
FROM telemetry WHERE source_id = :'src' AND run_id = :'run_id' AND device_id = 'pulse-dev-901' AND seq = 1
ON CONFLICT ON CONSTRAINT telemetry_identity DO NOTHING;
SELECT count(*) = 3 AS ok FROM telemetry WHERE source_id = :'src' AND run_id = :'run_id' \gset
\if :ok
  \echo '   ok'
\else
  DO $$ BEGIN RAISE EXCEPTION 'smoke check 1 failed: a replayed event created a second row'; END $$;
\endif

\echo '2. A late event must not overwrite newer device state'
INSERT INTO device_state AS d (source_id, device_id, run_id, seq, ts, heart_rate_bpm, spo2_pct,
                               steps_cumulative, skin_temp_c, battery_pct, activity)
VALUES (:'src', 'pulse-dev-901', :'run_id', 2, now() - INTERVAL '30 seconds', 110, 97, 140, 35.5, 90, 'walk')
ON CONFLICT (source_id, device_id) DO UPDATE SET
    run_id = EXCLUDED.run_id, seq = EXCLUDED.seq, ts = EXCLUDED.ts,
    heart_rate_bpm = EXCLUDED.heart_rate_bpm, spo2_pct = EXCLUDED.spo2_pct,
    steps_cumulative = EXCLUDED.steps_cumulative, skin_temp_c = EXCLUDED.skin_temp_c,
    battery_pct = EXCLUDED.battery_pct, activity = EXCLUDED.activity,
    last_seen_at = clock_timestamp()
WHERE EXCLUDED.ts > d.ts;
INSERT INTO device_state AS d (source_id, device_id, run_id, seq, ts, heart_rate_bpm, spo2_pct,
                               steps_cumulative, skin_temp_c, battery_pct, activity)
VALUES (:'src', 'pulse-dev-901', :'run_id', 1, now() - INTERVAL '90 seconds', 72, 98, 100, 35.2, 90, 'rest')
ON CONFLICT (source_id, device_id) DO UPDATE SET
    run_id = EXCLUDED.run_id, seq = EXCLUDED.seq, ts = EXCLUDED.ts,
    heart_rate_bpm = EXCLUDED.heart_rate_bpm, spo2_pct = EXCLUDED.spo2_pct,
    steps_cumulative = EXCLUDED.steps_cumulative, skin_temp_c = EXCLUDED.skin_temp_c,
    battery_pct = EXCLUDED.battery_pct, activity = EXCLUDED.activity,
    last_seen_at = clock_timestamp()
WHERE EXCLUDED.ts > d.ts;
SELECT coalesce(bool_and(seq = 2), false) AS ok FROM device_state
WHERE source_id = :'src' AND device_id = 'pulse-dev-901' \gset
\if :ok
  \echo '   ok'
\else
  DO $$ BEGIN RAISE EXCEPTION 'smoke check 2 failed: a late event overwrote newer device state'; END $$;
\endif

INSERT INTO dlq_events (dlq_id, source_id, run_id, device_id, seq, reason_code, rule, detail,
                        raw_line, raw_line_b64, origin, contract_version, connection_id,
                        line_no, ingested_at, validated_at)
VALUES ('dlq-smoke-1', :'src', :'run_id', NULL, NULL, 'malformed_json', 'parse', '{}',
        '{"device_id": "pulse-dev-90', 'eyJkZXZpY2VfaWQiOiAicHVsc2UtZGV2LTkw', 'live', 'v1', 'conn-1', 7, now(), now());

INSERT INTO reconciliation (source_id, run_id, device_id, seq, outcome)
VALUES (:'src', :'run_id', 'pulse-dev-901', 1, 'O1_stored');

\echo '3. Contract query: live view (one sample row, seq 2)'
SELECT count(*) = 1 AND bool_and(seq = 2) AS ok
FROM (SELECT device_id, seq, heart_rate_bpm, spo2_pct, skin_temp_c, steps_cumulative, battery_pct,
             activity, ts, now() - last_seen_at AS since_last_seen
      FROM device_state WHERE source_id = :'src') live \gset
\if :ok
  \echo '   ok'
\else
  DO $$ BEGIN RAISE EXCEPTION 'smoke check 3 failed: the live view query'; END $$;
\endif

\echo '4. Contract query: history (rows for both sample devices)'
SELECT count(DISTINCT device_id) = 2 AS ok
FROM (SELECT bucket, device_id, activity, avg_heart_rate_bpm
      FROM telemetry_1m WHERE run_id = :'run_id') hist \gset
\if :ok
  \echo '   ok'
\else
  DO $$ BEGIN RAISE EXCEPTION 'smoke check 4 failed: the history query'; END $$;
\endif

\echo '5. Contract query: unaccounted events (0)'
SELECT count(*) = 0 AS ok FROM reconciliation
WHERE source_id = :'src' AND run_id = :'run_id' AND outcome IN ('unexplained', 'pipeline_loss') \gset
\if :ok
  \echo '   ok'
\else
  DO $$ BEGIN RAISE EXCEPTION 'smoke check 5 failed: the unaccounted query'; END $$;
\endif

\echo '6. Contract query: DLQ by reason (malformed_json 1)'
SELECT coalesce(bool_and(reason_code = 'malformed_json' AND n = 1), false) AND count(*) = 1 AS ok
FROM (SELECT reason_code, count(*) AS n FROM dlq_events
      WHERE source_id = :'src' AND run_id = :'run_id' AND replay_of IS NULL
      GROUP BY reason_code) dlq \gset
\if :ok
  \echo '   ok'
\else
  DO $$ BEGIN RAISE EXCEPTION 'smoke check 6 failed: the DLQ by reason query'; END $$;
\endif

ROLLBACK;
\echo 'Smoke check passed; sample rows rolled back.'

-- PRC-08 check: late events and DLQ replays land in the right minute of telemetry_1m.
-- Inserts sample rows (source_id 'sample', never mixed with emu-1) for one throwaway
-- run, runs the real refresh policy, then deletes the rows and refreshes again. It
-- cannot roll back like smoke.sql: a refresh cannot run inside a transaction.
-- Run: psql -U pulse -d pulse -f late_history.sql
--
-- What it shows:
--   A. Events 5 s and 15 s late are in their minute at once: the last minute is not
--      materialized yet, so the real-time part of telemetry_1m reads them from telemetry.
--   B. A DLQ replay into an already materialized minute is in that minute after one
--      run of the refresh policy (1-day look-back).
--   C. A replay older than 1 day is not reached by the policy; one manual refresh over
--      its range puts it in.
\set ON_ERROR_STOP on
\set failed false

SELECT 'prc08-' || extract(epoch FROM now())::bigint AS run_id,
       date_trunc('minute', now()) - INTERVAL '10 minutes' AS m_old,
       date_trunc('minute', now()) - INTERVAL '2 days'     AS m_2d
\gset

SELECT j.job_id AS policy_job
FROM timescaledb_information.jobs j
JOIN timescaledb_information.continuous_aggregates c
  ON j.hypertable_schema = c.materialization_hypertable_schema
 AND j.hypertable_name = c.materialization_hypertable_name
WHERE c.view_name = 'telemetry_1m' AND j.proc_name = 'policy_refresh_continuous_aggregate'
\gset

-- telemetry_1m compared with the same aggregation computed straight from telemetry:
-- every minute of the run, with the same samples and average.
CREATE TEMP VIEW history_vs_raw AS
WITH raw AS (
    SELECT time_bucket(INTERVAL '1 minute', ts) AS bucket, run_id, device_id, activity,
           count(*)::integer AS samples, avg(heart_rate_bpm) AS avg_hr
    FROM telemetry GROUP BY 1, 2, 3, 4
)
SELECT r.run_id, r.bucket, r.samples AS raw_samples, h.samples AS history_samples,
       r.avg_hr, h.avg_heart_rate_bpm
FROM raw r
LEFT JOIN telemetry_1m h USING (bucket, run_id, device_id, activity);

\echo 'Setup: one on-time event 10 min ago and one 2 days ago, both materialized'
INSERT INTO telemetry (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct,
                       steps_cumulative, skin_temp_c, battery_pct, activity, is_late,
                       origin, ingested_at, validated_at)
VALUES ('sample', :'run_id', 'pulse-dev-001', 1, :'m_2d'::timestamptz  + INTERVAL '10 seconds', 70, 98, 100, 35.2, 90, 'rest', false, 'live', now(), now()),
       ('sample', :'run_id', 'pulse-dev-001', 2, :'m_old'::timestamptz + INTERVAL '10 seconds', 80, 98, 200, 35.2, 90, 'rest', false, 'live', now(), now());
CALL run_job(:policy_job);
CALL refresh_continuous_aggregate('telemetry_1m', :'m_2d'::timestamptz, :'m_2d'::timestamptz + INTERVAL '1 minute');

\echo 'A. Events 5 s and 15 s late are in their minute before any refresh (expect: t)'
INSERT INTO telemetry (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct,
                       steps_cumulative, skin_temp_c, battery_pct, activity, is_late,
                       origin, ingested_at, validated_at)
VALUES ('sample', :'run_id', 'pulse-dev-001', 12, now(),                         100, 97, 900, 35.5, 89, 'walk', false, 'live', now(), now()),
       ('sample', :'run_id', 'pulse-dev-001', 10, now() - INTERVAL '15 seconds', 110, 97, 880, 35.5, 89, 'walk', true,  'live', now(), now()),
       ('sample', :'run_id', 'pulse-dev-001', 11, now() - INTERVAL '5 seconds',  120, 97, 890, 35.5, 89, 'walk', false, 'live', now(), now());
SELECT coalesce(bool_and(history_samples IS NOT DISTINCT FROM raw_samples), false) AS ok
FROM history_vs_raw
WHERE run_id = :'run_id' AND bucket >= date_trunc('minute', now() - INTERVAL '15 seconds')
\gset
\echo :ok
\if :ok \else \set failed true \endif

\echo 'B. A DLQ replay into a materialized minute (10 min ago)'
INSERT INTO telemetry (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct,
                       steps_cumulative, skin_temp_c, battery_pct, activity, is_late,
                       origin, ingested_at, validated_at)
VALUES ('sample', :'run_id', 'pulse-dev-001', 3, :'m_old'::timestamptz + INTERVAL '20 seconds', 100, 98, 210, 35.2, 90, 'rest', false, 'dlq_replay', now(), now());
\echo '   before a refresh the minute still shows 1 sample (2 only if the policy ran just now):'
SELECT history_samples FROM history_vs_raw WHERE run_id = :'run_id' AND bucket = :'m_old';
CALL run_job(:policy_job);
\echo '   after one policy run: 2 samples, average 90 (expect: t)'
SELECT coalesce(bool_and(history_samples = 2 AND avg_heart_rate_bpm = 90), false) AS ok
FROM history_vs_raw WHERE run_id = :'run_id' AND bucket = :'m_old'
\gset
\echo :ok
\if :ok \else \set failed true \endif

\echo 'C. A DLQ replay 2 days old, past the 1-day look-back'
INSERT INTO telemetry (source_id, run_id, device_id, seq, ts, heart_rate_bpm, spo2_pct,
                       steps_cumulative, skin_temp_c, battery_pct, activity, is_late,
                       origin, ingested_at, validated_at)
VALUES ('sample', :'run_id', 'pulse-dev-001', 4, :'m_2d'::timestamptz + INTERVAL '20 seconds', 90, 98, 110, 35.2, 90, 'rest', false, 'dlq_replay', now(), now());
CALL run_job(:policy_job);
\echo '   after a policy run the minute still shows 1 sample (expect: t)'
SELECT coalesce(bool_and(history_samples = 1), false) AS ok
FROM history_vs_raw WHERE run_id = :'run_id' AND bucket = :'m_2d'
\gset
\echo :ok
\if :ok \else \set failed true \endif
CALL refresh_continuous_aggregate('telemetry_1m', :'m_2d'::timestamptz, :'m_2d'::timestamptz + INTERVAL '1 minute');
\echo '   after a manual refresh over its range: 2 samples, average 80 (expect: t)'
SELECT coalesce(bool_and(history_samples = 2 AND avg_heart_rate_bpm = 80), false) AS ok
FROM history_vs_raw WHERE run_id = :'run_id' AND bucket = :'m_2d'
\gset
\echo :ok
\if :ok \else \set failed true \endif

\echo 'Every minute of the run matches telemetry (expect: t)'
SELECT coalesce(bool_and(history_samples IS NOT DISTINCT FROM raw_samples
                AND abs(avg_heart_rate_bpm - avg_hr) < 1e-9), false) AS ok
FROM history_vs_raw WHERE run_id = :'run_id'
\gset
\echo :ok
\if :ok \else \set failed true \endif

-- Clean up: delete the run and refresh both ranges, so telemetry_1m drops its rows too.
DELETE FROM telemetry WHERE source_id = 'sample' AND run_id = :'run_id';
CALL refresh_continuous_aggregate('telemetry_1m', :'m_2d'::timestamptz, :'m_2d'::timestamptz + INTERVAL '1 minute');
CALL run_job(:policy_job);

\if :failed
    \echo 'PRC-08 check FAILED; sample rows removed.'
    DO $$ BEGIN RAISE EXCEPTION 'PRC-08 late-history check failed'; END $$;
\else
    \echo 'PRC-08 check passed; sample rows removed.'
\endif

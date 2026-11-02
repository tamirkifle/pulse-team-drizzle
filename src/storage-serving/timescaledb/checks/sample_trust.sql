-- Trust and health view (#26) check without the ingest sink: writes sample rows into
-- dlq_events and ingest_ledger under source_id 'sample', so they never mix with real ones (emu-1).
-- They go into the newest run in telemetry, so the view shows them with its default Run.
-- Expected on the view: DLQ by reason red (malformed_json 12, out_of_range 5, missing_field 3),
-- Disconnects 2, Down time 18.5 s, Producer drops 0.
-- Run it once; a second run fails on the duplicate keys. Remove the rows first with:
--   DELETE FROM dlq_events WHERE source_id = 'sample';
--   DELETE FROM ingest_ledger WHERE source_id = 'sample';
-- Run: docker exec -i pulse-timescaledb psql -U pulse -d pulse < src/storage-serving/timescaledb/checks/sample_trust.sql
\set ON_ERROR_STOP on

CREATE TEMP TABLE sample_run AS
SELECT run_id FROM telemetry ORDER BY ts DESC LIMIT 1;

-- 20 invalid lines: 12 malformed_json, 5 out_of_range, 3 missing_field
INSERT INTO dlq_events (dlq_id, source_id, run_id, device_id, seq, reason_code, rule, detail,
                        raw_line, raw_line_b64, origin, contract_version, connection_id, line_no,
                        ingested_at, validated_at)
SELECT format('sample-dlq-%s', n), 'sample', r.run_id,
       format('pulse-dev-9%s', lpad((n % 5 + 1)::text, 2, '0')), NULL,
       c.reason_code, c.rule,
       jsonb_build_array(jsonb_build_object('reason_code', c.reason_code, 'rule', c.rule, 'message', 'sample')),
       '{sample}', encode('{sample}'::bytea, 'base64'), 'live', 'sample', 'sample-conn', n,
       clock_timestamp() - INTERVAL '2 minutes', clock_timestamp() - INTERVAL '2 minutes'
FROM sample_run r,
     generate_series(1, 20) n,
     LATERAL (SELECT CASE WHEN n <= 12 THEN 'malformed_json' WHEN n <= 17 THEN 'out_of_range' ELSE 'missing_field' END AS reason_code,
                     CASE WHEN n <= 12 THEN 'json' WHEN n <= 17 THEN '/properties/spo2_pct/maximum' ELSE '/required' END AS rule) c;

-- A connection that drops twice (6.0 s and 12.5 s down) and never drops a line itself
INSERT INTO ingest_ledger (source_id, run_id, event, logged_at, connection_id, payload)
SELECT 'sample', r.run_id, e.event, clock_timestamp() - e.ago, e.conn, e.payload
FROM sample_run r, (VALUES
    ('connector_started',   INTERVAL '10 minutes', NULL,                 '{}'::jsonb),
    ('stream_connected',    INTERVAL '599 seconds', 'sample-c1',         '{}'::jsonb),
    ('stream_disconnected', INTERVAL '5 minutes',  'sample-c1',          '{"reason": "eof"}'::jsonb),
    ('stream_connected',    INTERVAL '294 seconds', 'sample-c2',         '{"down_s": 6.0, "reason": "eof"}'::jsonb),
    ('stream_disconnected', INTERVAL '2 minutes',  'sample-c2',          '{"reason": "eviction"}'::jsonb),
    ('stream_connected',    INTERVAL '107 seconds', 'sample-c3',         '{"down_s": 12.5, "reason": "eviction"}'::jsonb),
    ('producer_drops',      INTERVAL '1 minute',   'sample-c3',          '{"drops_total": 0}'::jsonb)
) AS e(event, ago, conn, payload);

SELECT (SELECT run_id FROM sample_run) AS run,
       (SELECT count(*) FROM dlq_events    WHERE source_id = 'sample') AS dlq_rows,
       (SELECT count(*) FROM ingest_ledger WHERE source_id = 'sample') AS ledger_rows;

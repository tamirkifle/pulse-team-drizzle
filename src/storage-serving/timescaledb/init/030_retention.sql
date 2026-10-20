-- STO-01: retention (sized for a laptop; values from the database contract).

SELECT add_retention_policy('telemetry',      INTERVAL '7 days');
SELECT add_retention_policy('quality_events', INTERVAL '7 days');
SELECT add_retention_policy('ingest_ledger',  INTERVAL '7 days');
SELECT add_retention_policy('telemetry_1m',   INTERVAL '90 days');

-- dlq_events is a plain table (its key is dlq_id, with no time column), so a
-- retention policy cannot apply. A scheduled job deletes rows older than 7 days.
CREATE OR REPLACE PROCEDURE pulse_dlq_retention(job_id integer, config jsonb)
LANGUAGE sql AS $$
    DELETE FROM dlq_events WHERE dlq_at < now() - INTERVAL '7 days';
$$;
SELECT add_job('pulse_dlq_retention', INTERVAL '1 hour');

-- STO-01: the Pulse schema, built from docs/contracts/database.md (v0, 2026-10-15).
-- Runs once, on the first start with an empty volume (infra/timescaledb/010_pulse_schema.sh).
-- After changing this file: make clean && make up.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ---------------------------------------------------------------- telemetry
-- Every valid event, one row per identity. Writer: Flink.
CREATE TABLE telemetry (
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
    is_late           boolean          NOT NULL,   -- set at first arrival; a replay does not change it
    origin            text             NOT NULL,   -- live, spill or dlq_replay
    ingested_at       timestamptz      NOT NULL,
    validated_at      timestamptz      NOT NULL,
    stored_at         timestamptz      NOT NULL DEFAULT clock_timestamp(),
    -- The identity is (source_id, run_id, device_id, seq). TimescaleDB needs the
    -- partition column in unique keys, and ts is fixed per identity.
    CONSTRAINT telemetry_identity UNIQUE (source_id, run_id, device_id, seq, ts)
);
SELECT create_hypertable('telemetry', by_range('ts', INTERVAL '1 hour'));
CREATE INDEX telemetry_device_ts_idx ON telemetry (device_id, ts DESC);
CREATE INDEX telemetry_run_idx       ON telemetry (run_id);

-- ------------------------------------------------------------- device_state
-- The latest reading per device, for the live view. Writer: Flink, with
--   ON CONFLICT (source_id, device_id) DO UPDATE ... WHERE EXCLUDED.ts > device_state.ts
-- so a late event never overwrites newer state. The writer sets last_seen_at = clock_timestamp().
CREATE TABLE device_state (
    source_id         text             NOT NULL,
    device_id         text             NOT NULL,
    run_id            text             NOT NULL,
    seq               integer          NOT NULL,
    ts                timestamptz      NOT NULL,
    heart_rate_bpm    double precision NOT NULL,
    spo2_pct          double precision NOT NULL,
    steps_cumulative  integer          NOT NULL,
    skin_temp_c       double precision NOT NULL,
    battery_pct       double precision NOT NULL,
    activity          text             NOT NULL,
    last_seen_at      timestamptz      NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_id, device_id)
);

-- ----------------------------------------------------------- quality_events
-- Data-quality observations from Flink: late, duplicate, gap_pending, gap_closed.
-- Insert-only; when each kind is written is in the database contract.
CREATE TABLE quality_events (
    source_id    text        NOT NULL,
    run_id       text        NOT NULL,
    device_id    text        NOT NULL,
    seq          integer     NOT NULL,   -- the seq the row is about; a gap has one row per missing seq
    kind         text        NOT NULL,
    detected_at  timestamptz NOT NULL,   -- an event time, never the wall clock
    CONSTRAINT quality_events_key UNIQUE (source_id, run_id, device_id, seq, kind, detected_at)
);
SELECT create_hypertable('quality_events', by_range('detected_at', INTERVAL '1 day'));

-- --------------------------------------------------------------- dlq_events
-- Every rejected line, so it can be inspected in SQL. Writer: the ingest sink.
-- Replay sets replayed_at. A plain table (its key is dlq_id); 030 cleans it after 7 days.
CREATE TABLE dlq_events (
    dlq_id            text        PRIMARY KEY,
    source_id         text        NOT NULL,
    run_id            text        NOT NULL,
    device_id         text,                 -- null if unreadable
    seq               integer,              -- null if unreadable
    reason_code       text        NOT NULL,
    rule              text        NOT NULL,
    detail            jsonb       NOT NULL,
    raw_line          text        NOT NULL,
    raw_line_b64      text        NOT NULL, -- the exact bytes, for replay
    origin            text        NOT NULL,
    replay_of         text,                 -- dlq_id of the previous attempt
    flags             text,
    contract_version  text        NOT NULL,
    connection_id     text        NOT NULL,
    line_no           integer     NOT NULL,
    ingested_at       timestamptz NOT NULL,
    validated_at      timestamptz NOT NULL,
    dlq_at            timestamptz NOT NULL DEFAULT clock_timestamp(),
    replayed_at       timestamptz
);
CREATE INDEX dlq_events_run_reason_idx ON dlq_events (run_id, reason_code);
CREATE INDEX dlq_events_dlq_at_idx     ON dlq_events (dlq_at);

-- ----------------------------------------------------------- reconciliation
-- One outcome for every expected seq of a run (ADR-0002). Writer: the reconciliation job.
CREATE TABLE reconciliation (
    source_id  text    NOT NULL,
    run_id     text    NOT NULL,
    device_id  text    NOT NULL,
    seq        integer NOT NULL,
    outcome    text    NOT NULL,   -- O1_stored ... O8_recovered, pipeline_loss, unexplained
    evidence   text,               -- a dlq_id, a ledger gap, or an anomaly_id
    PRIMARY KEY (source_id, run_id, device_id, seq)
);

-- ----------------------------------------------------- reconciliation_final
-- One row per run once make recon-final has run (#98): when, and the run's totals.
-- Writer: the reconciliation job's final pass (upsert, so a re-run replaces the row).
CREATE TABLE reconciliation_final (
    source_id    text        NOT NULL,
    run_id       text        NOT NULL,
    finalized_at timestamptz NOT NULL,
    expected     integer     NOT NULL,   -- expected seqs the final pass counted
    unaccounted  integer     NOT NULL,   -- pipeline_loss + unexplained; 0 passes M1
    PRIMARY KEY (source_id, run_id)
);

-- ------------------------------------------------------------ ingest_ledger
-- A copy of the ingest-ledger topic. Writer: the ingest sink.
CREATE TABLE ingest_ledger (
    source_id      text        NOT NULL,
    run_id         text        NOT NULL,
    event          text        NOT NULL,
    logged_at      timestamptz NOT NULL,
    connection_id  text,
    payload        jsonb       NOT NULL,
    -- run_id: one outage can write a `gap` record for each of two runs in the same ms
    CONSTRAINT ingest_ledger_key UNIQUE (source_id, run_id, logged_at, event)
);
SELECT create_hypertable('ingest_ledger', by_range('logged_at', INTERVAL '1 day'));

-- ----------------------------------------------------------- control_record
-- The emulator's ground truth for a run. Writer: the reconciliation job, on every pass.
CREATE TABLE control_record (
    source_id    text        NOT NULL,
    run_id       text        NOT NULL,
    recorded_at  timestamptz NOT NULL,   -- the entry's own timestamp, set by the emulator
    record_kind  text        NOT NULL,   -- lifecycle, control or anomaly
    scenario     text,
    anomaly_id   text        NOT NULL,
    details      jsonb       NOT NULL,
    coverage     text,                   -- seen / not_seen, set by reconciliation
    PRIMARY KEY (source_id, run_id, recorded_at, anomaly_id)  -- entries can share a millisecond
);

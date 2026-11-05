"""PRC-02/PRC-03: how one valid event becomes telemetry, device_state and quality_events rows.

Pure Python, so unit tests run without PyFlink (tests/unit/test_db_rows.py).
Columns and upsert rules are from docs/contracts/database.md (v1); the lateness
rule is ADR-0002. Times are sent as ISO-8601 text and cast to timestamptz in SQL.
"""
from datetime import datetime, timezone

# Lateness bound (ADR-0002): watermark = max ts seen - 10 s, per
# (source_id, run_id, device_id), as in plan-b-readiness/adr0002.py.
LATENESS_S = 10

# Identity (source_id, run_id, device_id, seq), plus ts because telemetry is a
# hypertable on ts. A replay updates the values but never is_late ("set at first
# arrival") or stored_at (so stored_at - ts stays the first-arrival delay, M3).
TELEMETRY_SQL = """
INSERT INTO telemetry (source_id, run_id, device_id, seq, ts,
    heart_rate_bpm, spo2_pct, steps_cumulative, skin_temp_c, battery_pct, activity,
    is_late, origin, ingested_at, validated_at)
VALUES (?, ?, ?, ?, CAST(? AS timestamptz),
    ?, ?, ?, ?, ?, ?,
    ?, ?, CAST(? AS timestamptz), CAST(? AS timestamptz))
ON CONFLICT (source_id, run_id, device_id, seq, ts) DO UPDATE SET
    heart_rate_bpm = EXCLUDED.heart_rate_bpm,
    spo2_pct = EXCLUDED.spo2_pct,
    steps_cumulative = EXCLUDED.steps_cumulative,
    skin_temp_c = EXCLUDED.skin_temp_c,
    battery_pct = EXCLUDED.battery_pct,
    activity = EXCLUDED.activity,
    origin = EXCLUDED.origin,
    ingested_at = EXCLUDED.ingested_at,
    validated_at = EXCLUDED.validated_at
"""

TELEMETRY_COLUMNS = [
    "source_id", "run_id", "device_id", "seq", "ts",
    "heart_rate_bpm", "spo2_pct", "steps_cumulative", "skin_temp_c", "battery_pct", "activity",
    "is_late", "origin", "ingested_at", "validated_at",
]

# Out-of-order guard: a late event never overwrites newer state.
DEVICE_STATE_SQL = """
INSERT INTO device_state (source_id, device_id, run_id, seq, ts,
    heart_rate_bpm, spo2_pct, steps_cumulative, skin_temp_c, battery_pct, activity,
    last_seen_at)
VALUES (?, ?, ?, ?, CAST(? AS timestamptz),
    ?, ?, ?, ?, ?, ?,
    clock_timestamp())
ON CONFLICT (source_id, device_id) DO UPDATE SET
    run_id = EXCLUDED.run_id,
    seq = EXCLUDED.seq,
    ts = EXCLUDED.ts,
    heart_rate_bpm = EXCLUDED.heart_rate_bpm,
    spo2_pct = EXCLUDED.spo2_pct,
    steps_cumulative = EXCLUDED.steps_cumulative,
    skin_temp_c = EXCLUDED.skin_temp_c,
    battery_pct = EXCLUDED.battery_pct,
    activity = EXCLUDED.activity,
    last_seen_at = clock_timestamp()
WHERE EXCLUDED.ts > device_state.ts
"""

DEVICE_STATE_COLUMNS = [
    "source_id", "device_id", "run_id", "seq", "ts",
    "heart_rate_bpm", "spo2_pct", "steps_cumulative", "skin_temp_c", "battery_pct", "activity",
]

# PRC-03. detected_at is an event time (see quality.py), so a row written again after
# a restart has the same key and is skipped.
QUALITY_EVENTS_SQL = """
INSERT INTO quality_events (source_id, run_id, device_id, seq, kind, detected_at)
VALUES (?, ?, ?, ?, ?, CAST(? AS timestamptz))
ON CONFLICT (source_id, run_id, device_id, seq, kind, detected_at) DO NOTHING
"""

QUALITY_EVENTS_COLUMNS = ["source_id", "run_id", "device_id", "seq", "kind", "detected_at"]


def event_time_ms(ts):
    """Event time as epoch milliseconds, from the contract's "2026-10-15T18:02:11.201Z"."""
    return int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S.%f%z").timestamp() * 1000)


def is_late(ts_ms, max_ts_ms):
    """True when the event is below the watermark, max ts seen - 10 s (ADR-0002).

    max_ts_ms is the highest ts seen for this key before this event, or None for the
    key's first event, which is never late. Same rule as plan-b-readiness/adr0002.py.
    """
    return max_ts_ms is not None and ts_ms < max_ts_ms - LATENESS_S * 1000


def telemetry_row(event, late):
    """The telemetry values for one ValidEvent, in TELEMETRY_COLUMNS order.

    Numbers are cast to the column types: JSON may give 130 for 130.0, and the
    sink needs a float for a double column.
    """
    return (
        event.source_id, event.run_id, event.device_id, int(event.seq), event.ts,
        float(event.heart_rate_bpm), float(event.spo2_pct), int(event.steps_cumulative),
        float(event.skin_temp_c), float(event.battery_pct), event.activity,
        bool(late), event.origin, event.ingested_at, event.validated_at,
    )


def device_state_row(event):
    """The device_state values for one ValidEvent, in DEVICE_STATE_COLUMNS order."""
    return (
        event.source_id, event.device_id, event.run_id, int(event.seq), event.ts,
        float(event.heart_rate_bpm), float(event.spo2_pct), int(event.steps_cumulative),
        float(event.skin_temp_c), float(event.battery_pct), event.activity,
    )


def ms_to_ts(ms):
    """Epoch milliseconds back to the contract's ts format, in UTC."""
    t = datetime.fromtimestamp(ms // 1000, tz=timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def quality_row(event, seq, kind, detected_at_ms):
    """The quality_events values for one row from quality.on_event, in QUALITY_EVENTS_COLUMNS order.

    The key columns come from the event that produced the row; seq is the row's own,
    which for a gap is the missing seq, not the event's.
    """
    return (event.source_id, event.run_id, event.device_id, int(seq), kind, ms_to_ts(detected_at_ms))

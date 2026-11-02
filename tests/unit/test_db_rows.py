"""PRC-02: the rows and SQL the thin-slice job sends to TimescaleDB."""
import json, pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import ROOT, load

valid_event = load(ROOT / "src" / "processing" / "job" / "valid_event.py", "valid_event")
db_rows = load(ROOT / "src" / "processing" / "job" / "db_rows.py", "db_rows")
producer = load(ROOT / "src" / "processing" / "tools" / "produce_example.py", "produce_example")


def event(**changes):
    """The contract example as a ValidEvent, with optional field changes."""
    return valid_event.parse(json.dumps(dict(producer.contract_example(), **changes)))


def test_event_time_ms():
    """The contract's ts format becomes epoch milliseconds, in UTC."""
    assert db_rows.event_time_ms("1970-01-01T00:00:01.250Z") == 1250


def test_late_means_below_max_ts_minus_10_s():
    """ADR-0002: below the watermark (max ts - 10 s) is late; at or above it is on time."""
    assert db_rows.is_late(19_999, 30_000) is True
    assert db_rows.is_late(20_000, 30_000) is False
    assert db_rows.is_late(25_000, 30_000) is False


def test_first_event_of_a_key_is_never_late():
    """No max ts yet, so no watermark."""
    assert db_rows.is_late(0, None) is False


def test_same_late_rule_as_plan_b_readiness():
    """The job's rule and PRC-09's adr0002.py flag the same events, one key at a time."""
    adr0002 = load(ROOT / "src" / "processing" / "plan-b-readiness" / "adr0002.py", "adr0002")
    offsets_s = [0, 1, 2, -5, 3, -20, -7.999, -8, -8.001, 4, -60]
    state, max_ts = adr0002.new_state(), None
    for i, offset in enumerate(offsets_s, start=1):
        ts = 1_800_000_000_000 + int(offset * 1000)
        e = dict(producer.contract_example(), seq=i, ts=adr0002.ms_ts(ts))
        theirs = next(r for r in adr0002.on_event(state, ("s", "r", "d"), e) if r["kind"] == "event")
        assert db_rows.is_late(ts, max_ts) is theirs["is_late"], f"seq {i}"
        max_ts = ts if max_ts is None else max(max_ts, ts)


def test_rows_match_their_sql():
    """Each row has one value per column and per ? placeholder."""
    tel = db_rows.telemetry_row(event(), False)
    dev = db_rows.device_state_row(event())
    assert len(tel) == len(db_rows.TELEMETRY_COLUMNS) == db_rows.TELEMETRY_SQL.count("?")
    assert len(dev) == len(db_rows.DEVICE_STATE_COLUMNS) == db_rows.DEVICE_STATE_SQL.count("?")
    assert dict(zip(db_rows.TELEMETRY_COLUMNS, tel))["is_late"] is False
    assert dict(zip(db_rows.DEVICE_STATE_COLUMNS, dev))["device_id"] == "pulse-dev-003"


def test_whole_numbers_become_floats_for_double_columns():
    """JSON may send 130 for a double column; the sink needs 130.0."""
    row = dict(zip(db_rows.TELEMETRY_COLUMNS, db_rows.telemetry_row(event(heart_rate_bpm=130), True)))
    assert row["heart_rate_bpm"] == 130.0 and isinstance(row["heart_rate_bpm"], float)


def test_telemetry_upsert_is_on_the_identity_and_keeps_is_late():
    """Upsert on the identity (+ ts); a replay never changes is_late or stored_at."""
    sql = " ".join(db_rows.TELEMETRY_SQL.split())
    assert "ON CONFLICT (source_id, run_id, device_id, seq, ts) DO UPDATE" in sql
    update = sql.split("DO UPDATE SET")[1]
    assert "is_late" not in update and "stored_at" not in update


def test_ms_to_ts_round_trips_with_event_time_ms():
    """PRC-03 writes detected_at from ms; it must parse back to the same instant."""
    for ts in ["2026-10-15T18:02:11.201Z", "2026-10-15T18:02:11.000Z", "1970-01-01T00:00:01.250Z"]:
        assert db_rows.ms_to_ts(db_rows.event_time_ms(ts)) == ts


def test_quality_row_matches_its_sql_and_uses_the_row_seq():
    """A gap row carries the missing seq, not the seq of the event that revealed it."""
    e = event(seq=15)
    row = db_rows.quality_row(e, 9, "gap_pending", db_rows.event_time_ms(e.ts))
    assert len(row) == len(db_rows.QUALITY_EVENTS_COLUMNS) == db_rows.QUALITY_EVENTS_SQL.count("?")
    row = dict(zip(db_rows.QUALITY_EVENTS_COLUMNS, row))
    assert (row["seq"], row["kind"], row["detected_at"]) == (9, "gap_pending", e.ts)


def test_quality_insert_skips_a_row_written_again():
    """A restart writes the same key again; the insert must skip it, not fail or update."""
    sql = " ".join(db_rows.QUALITY_EVENTS_SQL.split())
    assert sql.endswith(
        "ON CONFLICT (source_id, run_id, device_id, seq, kind, detected_at) DO NOTHING")


def test_device_state_has_the_out_of_order_guard():
    """database contract: a late event never overwrites newer state."""
    sql = " ".join(db_rows.DEVICE_STATE_SQL.split())
    assert "ON CONFLICT (source_id, device_id) DO UPDATE" in sql
    assert sql.endswith("WHERE EXCLUDED.ts > device_state.ts")

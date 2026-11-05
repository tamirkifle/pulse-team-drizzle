"""
The connector's partition key extraction.

device_of() deliberately avoids json.loads: the emulator silently evicts a
reader that falls behind, so the socket thread must do the minimum work per
line. It must also never raise on garbage, because an exception there costs us
the connection.
"""
import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT, sample

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")


def test_extracts_device_id_from_a_normal_line():
    assert conn.device_of(sample("normal.json").encode()) == "pulse-dev-003"


def test_extracts_device_id_even_when_fields_are_renamed():
    # during a schema-change window device_id is untouched, so keying still works
    assert conn.device_of(sample("schema-change.json").encode()) == "pulse-dev-005"


def test_returns_none_on_garbage_instead_of_raising():
    assert conn.device_of(b"NOT-JSON{{{[garbage line") is None


def test_returns_none_when_device_id_is_absent():
    assert conn.device_of(b'{"ts": "2026-10-01T12:00:00.000Z", "seq": 1}') is None


def test_handles_truncated_lines():
    # a corrupt-mode truncation: the key may be cut off mid-value
    assert conn.device_of(b'{"device_id": "pulse-dev-006", "ts":') == "pulse-dev-006"
    assert conn.device_of(b'{"device_i') is None


def test_extracts_device_id_from_a_garbage_line_that_names_one():
    # contracts/raw-events.md#examples: a garbage line still carries the id as
    # text, so it is keyed to its device instead of falling back to `unknown`
    assert conn.device_of(
        b"NOT-JSON{{{[garbage line from device pulse-dev-007") == "pulse-dev-007"


def test_accepts_device_ids_past_999():
    # schema.json was fixed to {3,} on 2026-10-15; the scan must not truncate
    assert conn.device_of(b'{"device_id": "pulse-dev-1000", "seq": 1}') == "pulse-dev-1000"

"""
The partition key, per contracts/raw-events.md#key.

A line with no readable device id is keyed `unknown` and flagged, rather than
dropped or given a null key, so it still lands in raw-events and can be replayed.
"""
import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT, sample

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")


def key_and_flags(line):
    """The path handle_line() takes: one scan, then key_for()."""
    return conn.key_for(conn.scan(line)[0])


def test_a_normal_line_is_keyed_by_its_device():
    key, flags = key_and_flags(sample("normal.json").encode())
    assert key == b"pulse-dev-003"
    assert flags == []


def test_a_garbage_line_that_names_a_device_is_keyed_by_it():
    key, flags = key_and_flags(
        b"NOT-JSON{{{[garbage line from device pulse-dev-002")
    assert key == b"pulse-dev-002"
    assert flags == []


def test_a_line_with_no_device_id_falls_back():
    key, flags = key_and_flags(b'{"device_i')
    assert key == b"unknown"
    assert flags == ["key_fallback"]


def test_the_key_is_always_bytes():
    for line in (sample("normal.json").encode(), b'{"device_i'):
        key, _ = key_and_flags(line)
        assert isinstance(key, bytes)

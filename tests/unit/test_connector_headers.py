"""
The raw-events headers, per contracts/raw-events.md#headers.

Metadata lives here and never in the value: schema.json is
additionalProperties:false, so anything added to the value stops the line from
being a valid event.
"""
import pathlib, re, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT, schema

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")

TS_PATTERN = schema()["properties"]["ts"]["pattern"]


def headers(line_no=1, flags=(), now=None):
    return dict(conn.headers_for(conn.base_headers("c-0001"), "r-20261101-1711-a7f3c2", line_no, flags, now))


def test_every_live_header_is_present():
    assert set(headers()) == {"source_id", "run_id", "connection_id", "origin",
                              "line_no", "ingested_at"}


def test_the_constant_values_come_from_the_contract():
    h = headers()
    assert h["source_id"] == conn.SOURCE_ID.encode()
    assert h["run_id"] == b"r-20261101-1711-a7f3c2"   # per line, from the run tracker
    assert h["connection_id"] == b"c-0001"
    assert h["origin"] == b"live"


def test_every_value_is_bytes():
    assert all(isinstance(v, bytes) for v in headers(flags=["oversize"]).values())


def test_line_no_is_decimal_text():
    assert headers(line_no=5821)["line_no"] == b"5821"


def test_ingested_at_matches_the_schema_timestamp_format():
    # the same pattern schema.json pins on ts, so a contract change breaks this too
    assert re.match(TS_PATTERN, headers(now=1760637731.204)["ingested_at"].decode())


def test_nullable_headers_are_omitted_rather_than_sent_empty():
    h = headers()
    assert "flags" not in h
    assert "replay_of" not in h


def test_flags_are_comma_separated():
    assert headers(flags=["key_fallback", "oversize"])["flags"] == b"key_fallback,oversize"

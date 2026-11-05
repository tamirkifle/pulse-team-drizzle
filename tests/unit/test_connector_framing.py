"""
Line framing and the 64 KB cap (T1.6).

The cap bounds memory per connection: a line that never ends cannot be buffered
forever. The emulator cannot produce such a line, so this is the only place the
behaviour is exercised.
"""
import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")


def test_complete_lines_come_out_without_flags():
    lines, rest, overlong = conn.frame(b'{"a": 1}\n{"b": 2}\n')
    assert [l for l, _ in lines] == [b'{"a": 1}', b'{"b": 2}']
    assert [f for _, f in lines] == [[], []]
    assert rest == b""
    assert overlong is False


def test_a_partial_line_stays_in_the_buffer():
    lines, rest, _ = conn.frame(b'{"a": 1}\n{"b"')
    assert [l for l, _ in lines] == [b'{"a": 1}']
    assert rest == b'{"b"'


def test_a_line_split_across_chunks_is_reassembled():
    lines, rest, overlong = conn.frame(b'{"dev')
    assert lines == []
    lines, rest, overlong = conn.frame(rest + b'ice_id": "x"}\n', overlong)
    assert [l for l, _ in lines] == [b'{"device_id": "x"}']
    assert rest == b""


def test_blank_lines_are_skipped():
    lines, _, _ = conn.frame(b'\n\n{"a": 1}\n')
    assert [l for l, _ in lines] == [b'{"a": 1}']


def test_an_oversize_complete_line_is_truncated_and_flagged():
    lines, rest, overlong = conn.frame(b"A" * (conn.MAX_LINE + 10) + b"\n")
    assert len(lines) == 1
    line, flags = lines[0]
    assert len(line) == conn.MAX_LINE
    assert flags == ["oversize"]
    assert rest == b""
    assert overlong is False


def test_an_unterminated_oversize_line_is_emitted_and_the_rest_discarded():
    lines, rest, overlong = conn.frame(b"A" * (conn.MAX_LINE + 10))
    assert [f for _, f in lines] == [["oversize"]]
    assert rest == b""
    assert overlong is True


def test_the_line_after_an_oversize_one_is_intact():
    _, rest, overlong = conn.frame(b"A" * (conn.MAX_LINE + 10))
    lines, rest, overlong = conn.frame(rest + b'AAAA\n{"a": 1}\n', overlong)
    assert [l for l, _ in lines] == [b'{"a": 1}']
    assert overlong is False
    assert rest == b""


def test_memory_stays_bounded_while_discarding():
    _, rest, overlong = conn.frame(b"A" * (conn.MAX_LINE + 10))
    _, rest, overlong = conn.frame(rest + b"A" * 50_000, overlong)
    assert rest == b""
    assert overlong is True

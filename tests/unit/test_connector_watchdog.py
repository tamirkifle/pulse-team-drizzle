"""
The silent-eviction backstop.

A pure predicate, so the threshold is testable without a socket or a real clock,
and greppable instead of being a literal buried in the read loop.
"""
import pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_under_test")


def test_a_short_gap_is_not_a_disconnect():
    assert conn.silent_too_long(0.0, conn.SILENCE_S - 0.1) is False


def test_the_boundary_itself_is_not_a_disconnect():
    assert conn.silent_too_long(0.0, conn.SILENCE_S) is False


def test_a_long_gap_is_treated_as_an_eviction():
    assert conn.silent_too_long(0.0, conn.SILENCE_S + 0.1) is True


def test_the_limit_is_overridable():
    assert conn.silent_too_long(0.0, 3.0, limit=2.0) is True


def test_the_default_sits_between_one_pass_and_the_eviction_time():
    # longer than a normal-10 pass (~1 s), shorter than measured eviction (84 s)
    assert 1.0 < conn.SILENCE_S < 84.0

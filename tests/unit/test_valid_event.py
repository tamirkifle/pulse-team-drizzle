"""PRC-01: the valid-events parser and the example producer agree with the contract."""
import json, pathlib, sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import ROOT, load

valid_event = load(ROOT / "src" / "processing" / "job" / "valid_event.py", "valid_event")
producer = load(ROOT / "src" / "processing" / "tools" / "produce_example.py", "produce_example")


def example():
    """A fresh copy of the contract example, so a test can change it freely."""
    return producer.contract_example()


def test_contract_example_parses():
    """The contract example parses, including its two null fields."""
    event = valid_event.parse(json.dumps(example()))
    assert event.device_id == "pulse-dev-003"
    assert event.seq == 412
    assert event.replay_of is None and event.aliases_applied is None


def test_parser_fields_match_contract_example():
    """The parser's fields are exactly the example's, so a contract change fails here."""
    assert set(valid_event.FIELDS) == set(example())


def test_bytes_are_accepted():
    """A value given as bytes parses the same as a str."""
    assert valid_event.parse(json.dumps(example()).encode()).seq == 412


@pytest.mark.parametrize("change", [
    lambda e: e.pop("run_id"),
    lambda e: e.update(hr_bpm=1),
])
def test_field_drift_is_rejected(change):
    """A missing field (run_id) or an extra one (the old name hr_bpm) is rejected."""
    event = example()
    change(event)
    with pytest.raises(ValueError, match="field set differs"):
        valid_event.parse(json.dumps(event))


@pytest.mark.parametrize("line", ["not json", "[1, 2]"])
def test_non_object_is_rejected(line):
    """Text that is not JSON, or JSON that is not an object, is rejected."""
    with pytest.raises(ValueError):
        valid_event.parse(line)


def test_count_steps_seq_and_line_no():
    """--count 3 sends three events from one device, with seq and line_no counting up."""
    sent = list(producer.events(example(), 3))
    assert [e["seq"] for e in sent] == [412, 413, 414]
    assert [e["line_no"] for e in sent] == [5821, 5822, 5823]
    assert {e["device_id"] for e in sent} == {"pulse-dev-003"}

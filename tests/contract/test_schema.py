"""
The data contract, executable.

Oct 12 call: "The emulator (schema.json) is the source of truth for fields and
ranges, not the original plan." These tests enforce that sentence. If Rahul
changes schema.json, the build goes red the same day instead of weeks later.
"""
import json, pathlib, sys
import pytest
from jsonschema import Draft7Validator

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import schema, sample, SAMPLES

V = Draft7Validator(schema())


def errors(payload: dict):
    return [e.message for e in V.iter_errors(payload)]


# ---------- the contract itself ----------

def test_schema_is_a_valid_draft7_schema():
    Draft7Validator.check_schema(schema())


def test_every_documented_field_is_required():
    required = set(schema()["required"])
    assert required == {"device_id", "ts", "seq", "heart_rate_bpm", "spo2_pct",
                        "steps_cumulative", "skin_temp_c", "battery_pct", "activity"}


def test_unknown_fields_are_rejected():
    """additionalProperties:false is what makes a renamed field detectable."""
    assert schema()["additionalProperties"] is False


# ---------- sample payloads ----------

def test_normal_payload_is_valid():
    assert errors(json.loads(sample("normal.json"))) == []


def test_late_payload_is_valid():
    """Late is a timing failure, NOT a schema failure. It must not reach the DLQ
    for the wrong reason."""
    assert errors(json.loads(sample("late-event.json"))) == []


def test_out_of_range_payload_is_rejected():
    errs = errors(json.loads(sample("corrupt-out-of-range.json")))
    assert errs, "heart_rate_bpm 9999 must fail the contract"
    assert any("9999" in e or "maximum" in e for e in errs)


def test_schema_change_payload_is_rejected_twice_over():
    """Renamed fields fail on both counts: the old names are missing and the new
    ones are not allowed."""
    errs = errors(json.loads(sample("schema-change.json")))
    joined = " ".join(errs)
    assert "heart_rate_bpm" in joined      # required field absent
    assert "hr_bpm" in joined              # unknown field present


def test_malformed_payload_is_not_even_json():
    with pytest.raises(json.JSONDecodeError):
        json.loads(sample("corrupt-malformed.txt"))


# ---------- boundaries ----------

@pytest.mark.parametrize("field,bad", [
    ("heart_rate_bpm", 44.9), ("heart_rate_bpm", 175.1),
    ("spo2_pct", 93.9),       ("spo2_pct", 100.1),
    ("skin_temp_c", 32.9),    ("skin_temp_c", 37.6),
    ("battery_pct", 4.9),     ("battery_pct", 100.1),
    ("steps_cumulative", -1), ("seq", 0),
])
def test_values_outside_the_documented_range_are_rejected(field, bad):
    p = json.loads(sample("normal.json")); p[field] = bad
    assert errors(p), f"{field}={bad} is outside the contract and must fail"


@pytest.mark.parametrize("bad_id", ["dev-003", "pulse-dev-3", "pulse-dev-03", ""])
def test_device_id_pattern_is_enforced(bad_id):
    p = json.loads(sample("normal.json")); p["device_id"] = bad_id
    assert errors(p)


@pytest.mark.parametrize("good_id", ["pulse-dev-001", "pulse-dev-999", "pulse-dev-1000"])
def test_device_ids_past_999_are_valid(good_id):
    """Fixed in Rahul's Oct 15 schema.json: the pattern was {3}, so ids above
    pulse-dev-999 failed the contract. It is now {3,}."""
    p = json.loads(sample("normal.json")); p["device_id"] = good_id
    assert errors(p) == []


@pytest.mark.parametrize("bad_ts", ["2026-10-01T12:00:01Z", "2026-10-01 12:00:01.123Z",
                                    "2026-10-01T12:00:01.123"])
def test_timestamp_must_be_iso8601_utc_with_milliseconds(bad_ts):
    p = json.loads(sample("normal.json")); p["ts"] = bad_ts
    assert errors(p)


def test_activity_is_a_closed_set():
    p = json.loads(sample("normal.json")); p["activity"] = "swim"
    assert errors(p)


def test_all_sample_payloads_are_accounted_for():
    """If Rahul adds a sample we have not classified, fail loudly."""
    known = {"normal.json", "late-event.json", "corrupt-out-of-range.json",
             "schema-change.json", "corrupt-malformed.txt", "dropout-gap.md"}
    assert {p.name for p in SAMPLES.iterdir()} == known

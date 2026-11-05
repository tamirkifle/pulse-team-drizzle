"""
The three worked examples in contracts/dlq-events.md, run through the real
mapping. Messages come verbatim from jsonschema, so these assert reason_code,
rule and the set of failures - the fields a GROUP BY and a replay depend on.
"""
import base64, json, pathlib, sys
import pytest
from jsonschema import Draft7Validator
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT, sample, schema

val = load(ROOT / "src" / "ingestion" / "validator" / "validator.py", "validator_under_test")

V = Draft7Validator(schema())
ENV = {"source_id": "emu-1", "run_id": "r-20261015-1", "connection_id": "c-0001",
       "line_no": 812, "ingested_at": "2026-10-15T18:00:40.100Z", "origin": "live",
       "replay_of": None, "flags": None}


def reject(line: bytes, env=None):
    obj, detail = val.failures(line, V)
    assert detail, "expected this line to be rejected"
    return val.dlq_record(line, obj, detail, env or ENV, "4346cc5e5b88")


def codes(rec):
    return [d["reason_code"] for d in rec["detail"]]


def test_a_clean_line_off_the_emulator_passes():
    obj, detail = val.failures(sample("normal.json").encode(), V)
    assert detail == []
    rec = val.valid_record(obj, ENV, "4346cc5e5b88")
    assert rec["device_id"] == obj["device_id"]
    assert rec["contract_version"] == "4346cc5e5b88"
    assert rec["aliases_applied"] is None
    assert rec["line_no"] == 812 and rec["origin"] == "live"


def test_truncated_json_is_malformed_json():
    line = b'{"device_id": "pulse-dev-006", "ts":'
    rec = reject(line)
    assert rec["reason_code"] == "malformed_json"
    assert rec["rule"] == "json"
    assert rec["seq"] is None
    # the id survives in the bytes even though the object never parsed
    assert rec["device_id"] == "pulse-dev-006"


def test_an_out_of_range_value_names_the_rule_that_failed():
    obj = json.loads(sample("normal.json"))
    obj["spo2_pct"] = 9999
    rec = reject(json.dumps(obj).encode())
    assert rec["reason_code"] == "out_of_range"
    assert rec["rule"] == "/properties/spo2_pct/maximum"
    assert rec["seq"] == obj["seq"]


def test_a_renamed_field_fails_twice_and_reports_the_missing_one_first():
    """This pair is how schema drift is recognised - dlq-events.md#rules."""
    obj = json.loads(sample("normal.json"))
    obj["hr_bpm"] = obj.pop("heart_rate_bpm")
    obj["spo2"] = obj.pop("spo2_pct")
    rec = reject(json.dumps(obj).encode())
    assert rec["reason_code"] == "missing_field"
    assert rec["rule"] == "/required"
    assert codes(rec) == ["missing_field", "missing_field", "unknown_field"]
    missing = {d["message"] for d in rec["detail"] if d["reason_code"] == "missing_field"}
    assert any("heart_rate_bpm" in m for m in missing)
    assert any("spo2_pct" in m for m in missing)


def test_a_json_array_is_not_an_object():
    rec = reject(b'[1, 2, 3]')
    assert rec["reason_code"] == "not_object"
    assert rec["device_id"] is None


def test_a_wrong_type_is_not_reported_as_out_of_range():
    obj = json.loads(sample("normal.json"))
    obj["seq"] = "twelve"
    rec = reject(json.dumps(obj).encode())
    assert rec["reason_code"] == "wrong_type"
    assert rec["rule"] == "/properties/seq/type"


def test_a_bad_device_id_is_a_pattern_failure():
    obj = json.loads(sample("normal.json"))
    obj["device_id"] = "dev-7"
    rec = reject(json.dumps(obj).encode())
    assert rec["reason_code"] == "bad_pattern"
    assert rec["rule"] == "/properties/device_id/pattern"


def test_the_exact_bytes_are_kept_for_replay():
    """ING-06 re-publishes raw_line_b64, so it must survive a non-utf8 line."""
    line = b'{"device_id": "pulse-dev-003", "note": "\xff\xfe"}'
    rec = reject(line)
    assert base64.b64decode(rec["raw_line_b64"]) == line
    assert rec["dlq_id"] == "emu-1:c-0001:812"


def test_contract_version_is_the_schema_digest():
    _, version = val.load_schema(ROOT / "emulator" / "schema.json")
    assert len(version) == 12 and int(version, 16) >= 0

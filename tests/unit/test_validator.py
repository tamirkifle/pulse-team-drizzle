"""
The three worked examples in contracts/dlq-events.md, run through the real
mapping. Messages come verbatim from jsonschema, so these assert reason_code,
rule and the set of failures - the fields a GROUP BY and a replay depend on.
"""
import base64, json, os, pathlib, sys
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


# --------------------------------------------------- alias map (ING-06)

RENAMES = {"hr_bpm": "heart_rate_bpm", "spo2": "spo2_pct"}
REPLAY_ENV = dict(ENV, connection_id="replay-20261107-1922-a7f3c2", line_no=1,
                  origin="dlq_replay", replay_of="emu-1:c-0001:812")


class Msg:
    def __init__(self, value, env):
        self._v = value
        self._h = [(k, str(v).encode()) for k, v in env.items() if v is not None]

    def value(self):
        return self._v

    def headers(self):
        return self._h

    def key(self):
        return b"pulse-dev-003"


class Producer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key=None, value=None):
        self.sent.append((topic, json.loads(value)))


def renamed_line(**extra):
    obj = json.loads(sample("normal.json"))
    obj["hr_bpm"] = obj.pop("heart_rate_bpm")
    obj["spo2"] = obj.pop("spo2_pct")
    obj.update(extra)
    return json.dumps(obj).encode()


def alias_map(tmp_path, version=1, aliases=RENAMES):
    path = tmp_path / "aliases.json"
    path.write_text(json.dumps({"version": version, "aliases": aliases}))
    return val.AliasMap(str(path))


def handled(line, env, aliases):
    p = Producer()
    val.handle(p, Msg(line, env), V, "4346cc5e5b88", aliases)
    return p.sent[0]


def test_a_replayed_renamed_line_passes_with_the_alias_map(tmp_path):
    topic, rec = handled(renamed_line(), REPLAY_ENV, alias_map(tmp_path))
    assert topic == val.VALID_TOPIC
    assert rec["aliases_applied"] == ["heart_rate_bpm", "spo2_pct"]
    assert rec["contract_version"] == "4346cc5e5b88+a1"
    assert "hr_bpm" not in rec and rec["heart_rate_bpm"] == json.loads(sample("normal.json"))["heart_rate_bpm"]
    assert rec["origin"] == "dlq_replay" and rec["replay_of"] == "emu-1:c-0001:812"


def test_a_live_renamed_line_is_never_mapped(tmp_path):
    """Mapping live lines is stretch goal S1 (valid-events.md#rules)."""
    topic, rec = handled(renamed_line(), ENV, alias_map(tmp_path))
    assert topic == val.DLQ_TOPIC
    assert rec["reason_code"] == "missing_field"
    assert rec["contract_version"] == "4346cc5e5b88"


def test_a_replayed_line_that_still_fails_keeps_its_original_bytes(tmp_path):
    line = renamed_line(battery_pct=500)
    topic, rec = handled(line, REPLAY_ENV, alias_map(tmp_path))
    assert topic == val.DLQ_TOPIC
    assert rec["reason_code"] == "out_of_range"
    assert base64.b64decode(rec["raw_line_b64"]) == line          # not the mapped object
    assert rec["contract_version"] == "4346cc5e5b88+a1"            # the map was applied
    assert rec["replay_of"] == "emu-1:c-0001:812"
    assert rec["dlq_id"] == "emu-1:replay-20261107-1922-a7f3c2:1"


def test_a_schema_name_already_present_is_not_overwritten(tmp_path):
    line = renamed_line(heart_rate_bpm=99.0)
    topic, rec = handled(line, REPLAY_ENV, alias_map(tmp_path))
    assert topic == val.DLQ_TOPIC
    assert rec["reason_code"] == "unknown_field"          # hr_bpm is still there
    assert rec["contract_version"] == "4346cc5e5b88+a1"   # spo2 was mapped


def test_aliases_never_chain():
    """Each rename is checked against the line as received, whatever the dict order."""
    for aliases in ({"a": "b", "b": "c"}, {"b": "c", "a": "b"}):
        out, applied = val.apply_aliases({"a": 1}, aliases)
        assert out == {"b": 1} and applied == ["b"]


def test_an_empty_map_changes_nothing(tmp_path):
    topic, rec = handled(renamed_line(), REPLAY_ENV, alias_map(tmp_path, 0, {}))
    assert topic == val.DLQ_TOPIC
    assert rec["contract_version"] == "4346cc5e5b88"


def test_the_repo_alias_map_ships_empty():
    """F1's "update validation" step adds the rename (ADR-0009, T2.8)."""
    doc = json.loads((ROOT / "src" / "ingestion" / "validator" / "aliases.json").read_text())
    assert doc == {"version": 0, "aliases": {}}


def test_an_edit_applies_to_the_next_replayed_line(tmp_path):
    amap = alias_map(tmp_path, 0, {})
    assert handled(renamed_line(), REPLAY_ENV, amap)[0] == val.DLQ_TOPIC
    # an editor's save: write a new file, rename it over the old one
    new = tmp_path / "new.json"
    new.write_text(json.dumps({"version": 1, "aliases": RENAMES}))
    new.replace(tmp_path / "aliases.json")
    assert handled(renamed_line(), REPLAY_ENV, amap)[0] == val.VALID_TOPIC


def test_an_unreadable_map_keeps_the_previous_one(tmp_path):
    amap = alias_map(tmp_path)
    assert amap.current() == (1, RENAMES)
    path = tmp_path / "aliases.json"
    for bad in ('{"version": 2, "aliases": {"hr_bpm": 7}}', '{"version": "2"}', "{not json"):
        path.write_text(bad)
        os.utime(path, ns=(path.stat().st_atime_ns, path.stat().st_mtime_ns + 1_000_000))
        assert amap.current() == (1, RENAMES)


def test_a_missing_map_is_the_empty_map(tmp_path):
    amap = val.AliasMap(str(tmp_path / "absent.json"))
    assert amap.current() == (0, {})
    topic, _ = handled(renamed_line(), REPLAY_ENV, amap)
    assert topic == val.DLQ_TOPIC

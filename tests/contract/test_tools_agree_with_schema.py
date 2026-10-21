"""
The tools keep their own copies of the field bounds so each stays standalone
(the console runs in a container with only two files; the probe runs anywhere).

That is fine, but the copies must never drift from schema.json, which the Oct 12
call made the source of truth. This test is what keeps them honest: change a
bound in the schema and every stale copy fails here, loudly, in CI.
"""
import pathlib, sys
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, schema, ROOT

TOOLS = ROOT / "src" / "tools"
monitor = load(TOOLS / "loss-monitor" / "loss_monitor.py", "lm_bounds")
console = load(TOOLS / "pulse-console" / "console.py", "console_bounds")
probe   = load(TOOLS / "baseline-probe" / "baseline_probe.py", "probe_bounds")


def schema_bounds():
    out = {}
    for field, spec in schema()["properties"].items():
        if "minimum" in spec or "maximum" in spec:
            out[field] = (spec.get("minimum"), spec.get("maximum"))
    return out


@pytest.mark.parametrize("name,table", [
    ("loss_monitor.RANGES", monitor.RANGES),
    ("console.RANGES",      console.RANGES),
    ("baseline_probe.BOUNDS", probe.BOUNDS),
])
def test_tool_bounds_match_the_schema(name, table):
    truth = schema_bounds()
    for field, (lo, hi) in table.items():
        assert field in truth, f"{name} bounds '{field}', which schema.json does not"
        s_lo, s_hi = truth[field]
        assert lo == s_lo, f"{name}[{field}] min {lo} != schema {s_lo}"
        assert hi == s_hi, f"{name}[{field}] max {hi} != schema {s_hi}"


@pytest.mark.parametrize("name,table", [
    ("loss_monitor.RANGES", monitor.RANGES),
    ("console.RANGES",      console.RANGES),
])
def test_detectors_check_every_bounded_field(name, table):
    """A field the schema bounds but the detector ignores is an undetectable
    poison value."""
    missing = set(schema_bounds()) - set(table) - {"seq"}
    assert not missing, f"{name} does not range-check: {sorted(missing)}"


def test_both_detectors_use_the_same_required_field_set():
    assert monitor.REQUIRED == console.REQUIRED == set(schema()["required"])

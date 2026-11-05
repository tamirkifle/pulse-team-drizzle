"""
The connector and validator serve exactly the metrics docs/contracts/metrics.md
names for them: names, types, label names, label values and buckets.

The contract is the source of truth. Change a row there and the code that no
longer matches fails here, in CI, before a panel goes blank.
"""
import pathlib, re, sys
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

CONTRACT = (ROOT / "docs" / "contracts" / "metrics.md").read_text()
DICTIONARY = (ROOT / "docs" / "contracts" / "data-dictionary.md").read_text()
conn = load(ROOT / "src" / "ingestion" / "connector.py", "connector_metrics_contract")
val = load(ROOT / "src" / "ingestion" / "validator" / "validator.py", "validator_metrics_contract")
SERVICES = {"connector": conn, "validator": val}


def contract_rows():
    """{metric: (type, labels, emitted_by)} from the Metrics table."""
    rows = {}
    for m in re.finditer(r"^\| `(pulse_[a-z_]+)` \| ([^|]+) \| ([^|]+) \| ([^|]+) \|", CONTRACT, re.M):
        name, kind, labels, by = (g.strip() for g in m.groups())
        rows[name] = (kind.split()[0], set(re.findall(r"`([a-z_]+)`", labels)), by)
    return rows


def label_values(label):
    """The backticked values in the Labels table's Notes column for one label.
    reason_code's values live in the data dictionary, which the Notes link to."""
    if label == "reason_code":
        table = DICTIONARY.split("**`reason_code`**", 1)[1].split("\n\n**", 1)[0]
        return set(re.findall(r"^\| `([a-z_]+)` \|", table, re.M))
    m = re.search(rf"^\| `{label}` \|.*\| ([^|]*) \|$", CONTRACT, re.M)
    return set(re.findall(r"`([a-z_]+)`", m.group(1)))


SUFFIXES = {"counter": ["_total"], "gauge": [""], "histogram": ["_bucket", "_count", "_sum"]}


def served(mod):
    """{metric: (type, labels)} as the service's registry exposes them. Fails on
    any sample name the type does not explain (prometheus_client's _created)."""
    out = {}
    for fam in mod.REG.collect():
        name = fam.name + ("_total" if fam.type == "counter" else "")
        allowed = {fam.name + s for s in SUFFIXES[fam.type]}
        extra = {s.name for s in fam.samples} - allowed
        assert not extra, f"{name} also serves {extra}, which metrics.md does not name"
        labels = set()
        for s in fam.samples:
            labels |= set(s.labels) - {"le"}
        out[name] = (fam.type, labels)
    return out


@pytest.mark.parametrize("service", SERVICES)
def test_each_service_serves_exactly_its_contract_rows(service):
    want = {n: (k, l) for n, (k, l, by) in contract_rows().items() if service in by}
    assert want, f"no contract rows for {service}"
    assert served(SERVICES[service]) == want


@pytest.mark.parametrize("label,values", [
    ("reason", set(conn.REASONS)),
    ("result", {"valid", "dlq"}),
    ("reason_code", set(val.CODE_ORDER)),
])
def test_label_values_match_the_contract(label, values):
    assert values == label_values(label)


@pytest.mark.parametrize("service", SERVICES)
def test_buckets_match_the_contract(service):
    m = re.search(r"uses these buckets, in seconds: ([0-9., and]+)\.", CONTRACT.replace("\n", " "))
    want = [float(x) for x in re.findall(r"[0-9.]+", m.group(1))] + [float("inf")]
    got = sorted({float(s.labels["le"]) for fam in SERVICES[service].REG.collect()
                  for s in fam.samples if s.name == "pulse_stage_delay_seconds_bucket"})
    assert got == want

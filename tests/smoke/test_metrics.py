"""
ING-07: Prometheus scrapes every connector and validator metric in
docs/contracts/metrics.md (#12's "done when").

Two layers, so a failure says which one broke: each container's own /metrics,
then Prometheus scraping it (the connector and validator jobs come from REL-03,
infra/prometheus/prometheus.yml). Skipped when the stack is not up.
"""
import json, os, pathlib, subprocess, sys, time, urllib.parse, urllib.request
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import port_open

CONTROL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
PROMETHEUS = f"http://localhost:{os.getenv('PROMETHEUS_PORT', '9090')}"

pytestmark = [
    pytest.mark.smoke,
    pytest.mark.skipif(not port_open("localhost", CONTROL_PORT),
                       reason="stack is not running - `make up` first"),
]

# metrics.md, the rows each service emits. test_metrics_contract.py keeps the
# code to these names; this checks they reach Prometheus.
METRICS = {
    "connector": ["pulse_connector_lines_total", "pulse_connector_connected",
                  "pulse_connector_reconnects_total", "pulse_connector_producer_drops_total",
                  "pulse_stage_delay_seconds_bucket"],
    "validator": ["pulse_validator_events_total", "pulse_validator_dlq_total",
                  "pulse_stage_delay_seconds_bucket"],
}
STAGE = {"connector": "ingest", "validator": "validate"}


def own_metrics(service):
    """GET /metrics from inside the container: no Prometheus involved."""
    code = "import urllib.request;print(urllib.request.urlopen('http://localhost:8000/metrics',timeout=3).read().decode())"
    return subprocess.run(["docker", "compose", "exec", "-T", service, "python", "-c", code],
                          capture_output=True, text=True, timeout=30).stdout


def query(promql):
    url = f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": promql})
    with urllib.request.urlopen(url, timeout=5) as r:
        return json.loads(r.read())["data"]["result"]


def needs_job(service):
    """Skip the Prometheus layer when prometheus.yml has no job for the service
    yet (REL-03, #69 adds it). The container layer still runs."""
    try:
        with urllib.request.urlopen(f"{PROMETHEUS}/api/v1/status/config", timeout=5) as r:
            config = json.loads(r.read())["data"]["yaml"]
    except OSError as e:
        pytest.fail(f"prometheus not answering ({e})")
    if f"job_name: {service}\n" not in config:
        pytest.skip(f"no `{service}` job in infra/prometheus/prometheus.yml yet (REL-03, #69)")


def until(check, tries=15, every=2):
    """Retry while Prometheus catches up (5 s scrape interval)."""
    last = None
    for _ in range(tries):
        try:
            last = check()
        except OSError as e:
            last = f"not answering ({e})"
        if last is True:
            return True
        time.sleep(every)
    return last


@pytest.mark.parametrize("service", METRICS)
def test_the_container_serves_its_metrics(service):
    text = own_metrics(service)
    missing = [m for m in METRICS[service] if m not in text]
    assert not missing, f"{service} /metrics lacks {missing}"
    assert f'stage="{STAGE[service]}"' in text


@pytest.mark.parametrize("service", METRICS)
def test_prometheus_has_the_target_up(service):
    needs_job(service)
    def check():
        with urllib.request.urlopen(f"{PROMETHEUS}/api/v1/targets", timeout=5) as r:
            targets = json.loads(r.read())["data"]["activeTargets"]
        mine = [t for t in targets if t["labels"].get("job") == service]
        if not mine:
            return f"no `{service}` job in infra/prometheus/prometheus.yml (REL-03)"
        return True if all(t["health"] == "up" for t in mine) else [t["lastError"] for t in mine]
    result = until(check)
    assert result is True, result


@pytest.mark.parametrize("service", METRICS)
def test_prometheus_has_every_metric_from_its_own_job_only(service):
    needs_job(service)
    for metric in METRICS[service]:
        def check():
            jobs = {r["metric"].get("job") for r in query(f"count by (job) ({metric})")}
            if metric.startswith("pulse_stage_delay"):
                return True if service in jobs else f"{metric} not scraped from {service}: {jobs}"
            return True if jobs == {service} else f"{metric} scraped from {jobs or 'nowhere'}"
        result = until(check)
        assert result is True, result


@pytest.mark.parametrize("service", METRICS)
def test_each_job_reports_only_its_own_stage(service):
    needs_job(service)
    def check():
        stages = {r["metric"]["stage"]
                  for r in query(f'count by (stage) (pulse_stage_delay_seconds_bucket{{job="{service}"}})')}
        return True if stages == {STAGE[service]} else f"{service} stages: {stages}"
    result = until(check)
    assert result is True, result

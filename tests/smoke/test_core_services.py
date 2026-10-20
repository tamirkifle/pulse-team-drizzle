"""
REL-02: every core service in docker-compose.yml comes up healthy under `make up`.
Skipped automatically when the stack is not up, so CI stays green without Docker.
"""
import json, pathlib, subprocess, sys, urllib.request
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import port_open

pytestmark = [
    pytest.mark.smoke,
    pytest.mark.skipif(not port_open("localhost", 9001),
                       reason="stack is not running - `make up` first"),
]

# Every default-profile service with a healthcheck. The connector has none yet
# (deployment.md, open question), so it only has to be running.
HEALTHY = {"emulator", "kafka", "flink-jobmanager", "flink-taskmanager",
           "timescaledb", "prometheus", "grafana"}


def services():
    out = subprocess.run(["docker", "compose", "ps", "--format", "json"],
                         capture_output=True, text=True, timeout=30).stdout
    rows = [json.loads(l) for l in out.splitlines() if l.strip()]
    rows = rows[0] if len(rows) == 1 and isinstance(rows[0], list) else rows
    return {r["Service"]: r for r in rows}


def get(url):
    with urllib.request.urlopen(url, timeout=5) as r:
        return r.read()


def test_every_core_service_is_healthy():
    s = services()
    unhealthy = {n: s.get(n, {}).get("Health", "missing") for n in HEALTHY
                 if s.get(n, {}).get("Health") != "healthy"}
    assert not unhealthy, f"not healthy: {unhealthy}"
    assert s.get("connector", {}).get("State") == "running"


def test_flink_has_a_taskmanager_with_free_slots():
    o = json.loads(get("http://localhost:8082/overview"))
    assert o["taskmanagers"] >= 1
    assert o["slots-total"] >= 2


def test_flink_image_has_pyflink_and_the_kafka_connector():
    """The Processing pod's PyFlink job needs both inside the team image."""
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "flink-jobmanager", "bash", "-c",
         "python -c 'import pyflink' && ls /opt/flink/lib"],
        capture_output=True, text=True, timeout=60)
    assert out.returncode == 0, out.stderr
    assert "flink-sql-connector-kafka" in out.stdout


@pytest.mark.parametrize("service,key", [
    ("flink-jobmanager", "jobmanager.memory.process.size"),
    ("flink-taskmanager", "taskmanager.memory.process.size"),
])
def test_flink_containers_have_headroom_above_process_size(service, key):
    """The JVM runs past process.size and the Python workers need room (T43)."""
    def sh(cmd):
        return subprocess.run(["docker", "compose", "exec", "-T", service, "sh", "-c", cmd],
                              capture_output=True, text=True, timeout=30).stdout
    limit_mb = int(sh("cat /sys/fs/cgroup/memory.max")) // 2**20
    line = [l for l in sh("env").splitlines() if key in l][0]
    process_mb = int(line.split(":")[1].strip().rstrip("m"))
    assert limit_mb >= process_mb + 128, f"{service}: limit {limit_mb} MB, process.size {process_mb} MB"


def test_jobs_are_submitted_from_flink_client():
    """The `flink run` client must not share the JobManager's memory."""
    out = subprocess.run(["docker", "compose", "run", "--rm", "flink-client",
                          "list", "-m", "flink-jobmanager:8081"],
                         capture_output=True, text=True, timeout=120)
    assert out.returncode == 0, out.stderr[-500:]


def test_timescaledb_has_the_extension():
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "timescaledb", "psql", "-U", "pulse",
         "-d", "pulse", "-tAc",
         "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"],
        capture_output=True, text=True, timeout=30).stdout.strip()
    assert out, "the timescaledb extension is not installed in database pulse"


def test_prometheus_scrapes_its_targets():
    r = json.loads(get("http://localhost:9090/api/v1/targets"))
    targets = r["data"]["activeTargets"]
    assert targets and all(t["health"] == "up" for t in targets), targets


def test_grafana_allows_a_1s_refresh():
    """ADR-0003: the live view refreshes every 1 s; Grafana's default floor is 5 s."""
    assert json.loads(get("http://localhost:3000/api/health"))["database"] == "ok"
    out = subprocess.run(["docker", "compose", "exec", "-T", "grafana", "env"],
                         capture_output=True, text=True, timeout=30).stdout
    assert "GF_DASHBOARDS_MIN_REFRESH_INTERVAL=1s" in out

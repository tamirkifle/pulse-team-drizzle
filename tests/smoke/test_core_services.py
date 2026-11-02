"""
REL-02, REL-03 and #71: every core service in docker-compose.yml comes up healthy under `make up`.
Skipped automatically when the stack is not up, so CI stays green without Docker.
"""
import json, os, pathlib, subprocess, sys, time, urllib.parse, urllib.request
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import port_open

# Same variables and defaults as docker-compose.yml, so a moved port still works.
CONTROL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
FLINK_UI = f"http://localhost:{os.getenv('FLINK_UI_PORT', '8082')}"
PROMETHEUS = f"http://localhost:{os.getenv('PROMETHEUS_PORT', '9090')}"
GRAFANA = f"http://localhost:{os.getenv('GRAFANA_PORT', '3000')}"

pytestmark = [
    pytest.mark.smoke,
    pytest.mark.skipif(not port_open("localhost", CONTROL_PORT),
                       reason="stack is not running - `make up` first"),
]

# Every default-profile service with a healthcheck. The connector and validator
# are healthy when their /metrics answers (ING-07).
HEALTHY = {"emulator", "kafka", "kafka-exporter", "connector", "validator", "ingest-sink",
           "flink-jobmanager", "flink-taskmanager", "timescaledb", "prometheus", "grafana"}


def services():
    out = subprocess.run(["docker", "compose", "ps", "-a", "--format", "json"],   # -a: one-shots too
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
    """A job submitted now must get a slot, not wait forever."""
    o = json.loads(get(f"{FLINK_UI}/overview"))
    assert o["taskmanagers"] >= 1
    assert o["slots-available"] >= 1, f"no free slot: {o['slots-available']} of {o['slots-total']}"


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


def test_timescaledb_init_completed():
    """The marker is written last, so its row means every schema file applied."""
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "timescaledb", "psql", "-U", "pulse",
         "-d", "pulse", "-tAc", "SELECT count(*) FROM pulse_meta.init_done"],
        capture_output=True, text=True, timeout=30)
    assert out.stdout.strip() not in ("", "0"), out.stderr


def test_published_ports_are_loopback_only():
    """Default passwords (admin/admin, pulse/pulse) must not be reachable from the LAN."""
    if os.getenv("BIND_ADDR", "127.0.0.1") != "127.0.0.1":
        pytest.skip("BIND_ADDR opens the ports on purpose")
    out = subprocess.run(["docker", "compose", "ps", "--format", "{{.Ports}}"],
                         capture_output=True, text=True, timeout=30).stdout
    published = [p.strip() for line in out.splitlines() for p in line.split(",") if "->" in p]
    assert published, "no published ports found"
    assert all(p.startswith("127.0.0.1:") for p in published), published


def test_timescaledb_has_the_extension():
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "timescaledb", "psql", "-U", "pulse",
         "-d", "pulse", "-tAc",
         "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"],
        capture_output=True, text=True, timeout=30).stdout.strip()
    assert out, "the timescaledb extension is not installed in database pulse"


def targets():
    """Prometheus's active targets, retried: it answers 503 or refuses while it starts."""
    for _ in range(15):
        try:
            return json.loads(get(f"{PROMETHEUS}/api/v1/targets"))["data"]["activeTargets"]
        except OSError:
            time.sleep(2)
    pytest.fail("Prometheus is not answering /api/v1/targets")


def query(promql):
    url = f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": promql})
    return json.loads(get(url))["data"]["result"]


# REL-03: the targets that exist today. connector and validator join when ING-07
# serves /metrics; right after startup a target is "unknown" until its first scrape.
@pytest.mark.parametrize("job, instances", [
    ("prometheus", 1),
    ("kafka-exporter", 1),
    ("flink", 2),                     # JobManager and TaskManager
])
def test_prometheus_target_is_up(job, instances):
    health = None
    for _ in range(15):
        health = sorted(t["health"] for t in targets() if t["labels"].get("job") == job)
        if health == ["up"] * instances:
            return
        time.sleep(2)
    assert health == ["up"] * instances, f"{job} target health: {health}"


def test_every_contract_source_has_a_scrape_job():
    """docs/contracts/metrics.md: connector and validator are scraped as soon as
    ING-07 lands, with no change here."""
    jobs = {t["labels"]["job"] for t in targets()}
    missing = {"kafka-exporter", "flink", "connector", "validator"} - jobs
    assert not missing, f"no scrape job for: {missing}"


def test_consumer_lag_is_scraped_for_the_validator():
    """The validator's group is always there in the core stack, so its lag must be."""
    for _ in range(15):
        if query('kafka_consumergroup_lag{consumergroup="pulse-validator"}'):
            return
        time.sleep(2)
    pytest.fail("no kafka_consumergroup_lag series for group pulse-validator")


def test_grafana_allows_a_1s_refresh():
    """ADR-0003: the live view refreshes every 1 s; Grafana's default floor is 5 s."""
    assert json.loads(get(f"{GRAFANA}/api/health"))["database"] == "ok"
    out = subprocess.run(["docker", "compose", "exec", "-T", "grafana", "env"],
                         capture_output=True, text=True, timeout=30).stdout
    assert "GF_DASHBOARDS_MIN_REFRESH_INTERVAL=1s" in out


def thin_slice_jobs():
    jobs = json.loads(get(f"{FLINK_UI}/jobs/overview"))["jobs"]
    return [j for j in jobs if j["name"] == "prc-02-thin-slice" and j["state"] == "RUNNING"]


def test_make_up_runs_exactly_one_thin_slice_job():
    """#71: `make up` submits the PRC-02 job, so the live view fills with no manual step."""
    for _ in range(60):               # the submit runs once Flink and the database are healthy
        if thin_slice_jobs():
            break
        time.sleep(2)
    assert len(thin_slice_jobs()) == 1, f"running thin-slice jobs: {thin_slice_jobs()}"


def test_a_second_up_keeps_the_same_job():
    """#71: another `up` must neither add a copy nor recreate Flink and lose the job."""
    before = [j["jid"] for j in thin_slice_jobs()]
    if not before:
        pytest.skip("no thin-slice job running (FLINK_JOB= make up?)")
    # What `make up` runs, with the Makefile's variable. Not --wait: it reports
    # flink-job's exit as a failure.
    out = subprocess.run(["docker", "compose", "up", "-d", "--build"],
                         env={**os.environ, "BUILDX_NO_DEFAULT_ATTESTATIONS": "1"},
                         capture_output=True, text=True, timeout=600)
    assert out.returncode == 0, out.stderr[-500:]
    for _ in range(60):               # let the submitter finish before counting
        if services().get("flink-job", {}).get("State") == "exited":
            break
        time.sleep(2)
    assert services()["flink-job"]["ExitCode"] == 0
    assert [j["jid"] for j in thin_slice_jobs()] == before

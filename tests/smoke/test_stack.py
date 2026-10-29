"""
End-to-end checks against a running stack. Start it with `make up`.
Skipped automatically when the stack is not up, so CI stays green without Docker.
"""
import json, os, pathlib, socket, subprocess, sys, time
import pytest
from jsonschema import Draft7Validator

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import schema, port_open

CONTROL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
DATA_PORT = int(os.getenv("EMULATOR_DATA_PORT", "9000"))

pytestmark = [
    pytest.mark.smoke,
    pytest.mark.skipif(not port_open("localhost", CONTROL_PORT),
                       reason="stack is not running - `make up` first"),
]
import urllib.request

TOPICS = {"raw-events", "ingest-ledger", "valid-events", "dlq-events"}


def ctl(path):
    with urllib.request.urlopen(f"http://localhost:{CONTROL_PORT}{path}", timeout=5) as r:
        return json.load(r)


def kafka(*args):
    return subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka", *args],
        capture_output=True, text=True, timeout=60).stdout


def test_control_api_answers():
    s = ctl("/status")
    assert s["running"] is True, "stream is stopped - POST /start"
    assert s["device_count"] >= 1


def test_data_port_is_accepting_connections():
    assert port_open("localhost", DATA_PORT)


def test_all_four_topics_exist():
    out = kafka("/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server", "localhost:9092", "--list")
    assert TOPICS <= set(out.split())


def total(topic):
    out = kafka("/opt/kafka/bin/kafka-get-offsets.sh",
                "--bootstrap-server", "localhost:9092", "--topic", topic)
    return sum(int(l.rsplit(":", 1)[1]) for l in out.strip().splitlines() if ":" in l)


def test_raw_events_is_receiving():
    before = total("raw-events")
    time.sleep(5)
    assert total("raw-events") > before, "no new messages in raw-events - is the connector up?"


def test_valid_events_is_receiving():
    """The validator is the only consumer in the stack: if it stops, this stops."""
    before = total("valid-events")
    time.sleep(5)
    assert total("valid-events") > before, "no new messages in valid-events - is the validator up?"


def test_a_real_message_off_the_wire_satisfies_the_contract():
    """The end-to-end proof: real bytes, real socket, through Kafka, still valid."""
    out = kafka("/opt/kafka/bin/kafka-console-consumer.sh",
                "--bootstrap-server", "localhost:9092", "--topic", "raw-events",
                "--from-beginning", "--max-messages", "20", "--timeout-ms", "20000")
    lines = [l for l in out.strip().splitlines() if l.startswith("{")]
    assert lines, "consumed nothing from raw-events"
    v = Draft7Validator(schema())
    valid = [l for l in lines if not list(v.iter_errors(json.loads(l)))]
    assert valid, "no message in raw-events matched schema.json"


def test_connector_lifecycle_is_in_the_ledger():
    """A seq gap can only be blamed correctly if our own downtime is recorded."""
    out = kafka("/opt/kafka/bin/kafka-console-consumer.sh",
                "--bootstrap-server", "localhost:9092", "--topic", "ingest-ledger",
                # the topic outlives a restart, so the first records on it may be
                # the tail of an earlier connector's life, not this one's start
                "--from-beginning", "--max-messages", "20", "--timeout-ms", "15000")
    events = {json.loads(l)["event"] for l in out.strip().splitlines() if l.startswith("{")}
    assert "stream_connected" in events

"""
ING-09, T2.5: late events across a profile change land in the old run, and the
new run has no collisions and no false gaps (docs/test-plan.md).

Needs the emulator, Kafka and the connector (`make up`). Takes about a minute.
Skipped automatically when the stack is not up, so CI stays green without Docker.

Set RUN_BOUNDARY_OLD_RUN_S=600 for T2.4 (profile change 10 minutes into a run).
"""
import collections, json, os, pathlib, sys, time, urllib.request
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, port_open, ROOT

CONTROL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
KAFKA = os.getenv("KAFKA_BOOTSTRAP", f"localhost:{os.getenv('KAFKA_PORT', '29092')}")
OLD_RUN_S = float(os.getenv("RUN_BOUNDARY_OLD_RUN_S", "20"))
PROFILE = os.getenv("RUN_BOUNDARY_PROFILE", "soak-200")

pytestmark = [
    pytest.mark.smoke,
    pytest.mark.skipif(not port_open("localhost", CONTROL_PORT),
                       reason="stack is not running - `make up` first"),
]


def inject_late(count=60, delay_s=5):
    req = urllib.request.Request(
        f"http://localhost:{CONTROL_PORT}/inject",
        json.dumps({"scenario": "late", "params": {"count": count, "delay_s": delay_s}}).encode(),
        {"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as r:
        assert json.load(r)["ok"]


def raw_end_offsets(consumer, topic="raw-events"):
    from confluent_kafka import TopicPartition
    parts = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts}


def read_raw(consumer, start, topic="raw-events"):
    """Every raw-events record from the start offsets to the end, per partition
    in offset order (one device is always on one partition)."""
    from confluent_kafka import TopicPartition
    end = raw_end_offsets(consumer, topic)
    out = []
    for p, lo in start.items():
        if end[p] <= lo:
            continue
        consumer.assign([TopicPartition(topic, p, lo)])
        while True:
            m = consumer.poll(5)
            assert m is not None, f"partition {p} stopped before offset {end[p]}"
            if m.error():
                continue
            out.append(m)
            if m.offset() >= end[p] - 1:
                break
    return out


def run_start(ctl):
    """pulsectl run start; returns the printed run_id."""
    import io, contextlib
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        assert ctl.main(["run", "start", "--profile", PROFILE]) == 0
    return buf.getvalue().strip()


def test_late_across_a_profile_change_lands_in_the_old_run():
    ck = pytest.importorskip("confluent_kafka")
    ctl = load(ROOT / "src" / "ingestion" / "pulsectl.py", "pulsectl_smoke")
    runs = load(ROOT / "src" / "ingestion" / "runs.py", "runs_smoke")
    ctl.BOOTSTRAP = KAFKA

    old_run = run_start(ctl)                    # a fresh run, so the old run is known
    time.sleep(OLD_RUN_S)
    consumer = ck.Consumer({"bootstrap.servers": KAFKA, "group.id": f"smoke-runs-{os.getpid()}",
                            "enable.auto.commit": False})
    start = raw_end_offsets(consumer)
    inject_late(count=60, delay_s=5)
    time.sleep(1)
    new_run = run_start(ctl)
    time.sleep(20)                              # the late events (5 s) and a margin
    records = read_raw(consumer, start)
    consumer.close()

    by_device = collections.defaultdict(list)   # device -> [(run, seq or None)] in order
    for m in records:
        run = dict(m.headers())["run_id"].decode()
        dev, seq, _ = runs.scan(m.value())
        by_device[dev].append((run, seq))

    seen = collections.Counter(run for lines in by_device.values() for run, _ in lines)
    assert set(seen) == {old_run, new_run}, (old_run, new_run, dict(seen))

    stragglers = 0
    for dev, lines in by_device.items():
        for run in (old_run, new_run):
            seqs = [s for r, s in lines if r == run and s is not None]
            unreadable = sum(1 for r, s in lines if r == run and s is None)
            if not seqs:
                continue
            assert len(seqs) == len(set(seqs)), (dev, run, "duplicate seq")
            low = 1 if run == new_run else min(seqs)
            assert (max(seqs) - low + 1) - len(seqs) == unreadable, (dev, run, sorted(seqs))
        first_new = next((i for i, (r, _) in enumerate(lines) if r == new_run), None)
        if first_new is not None:
            stragglers += sum(1 for r, _ in lines[first_new:] if r == old_run)

    print(f"\nT2.5: {len(records)} lines, {len(by_device)} devices, old run {old_run}, "
          f"new run {new_run}, {stragglers} old-run lines after their device's reset")
    # the T2.5 case exists in this run: old-run events that arrived after their
    # device had started the new run, and still carry the old run
    assert stragglers > 0

"""Build the PRC-09 input from the late and dropout samples, plus what a correct job must report.

    python make_samples.py            -> input/arrivals.jsonl, input/batches/*.jsonl, input/expected.json

Every line is a valid-events value (docs/contracts/valid-events.md), in arrival order.
Four keys, at 1 Hz:

| key | what | built from |
|---|---|---|
| emu-1 / r-prc09-1 / pulse-dev-002 | seq 1104 held 6.5 s (emulator-like, inside the 10 s bound); seq 1115 held 12.5 s (past the bound); seq 1120 sent twice | emulator/sample-payloads/late-event.json |
| emu-1 / r-prc09-1 / pulse-dev-003 | 10 s dropout: 4812 at 12:00:01.123, then 4822 at 12:00:11.431 | emulator/sample-payloads/dropout-gap.md |
| emu-1 / r-prc09-1 / pulse-dev-001 | clean | — |
| emu-1 / r-prc09-2 / pulse-dev-001 | a second run: seq restarts at 1 | ADR-0002 run boundaries |
"""
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
OUT = HERE / "input"
# Spark reads one file per micro-batch, so state must survive across batches. 40 files is
# about 1 s of input each, like a 1 s trigger on Kafka. Spark's watermark trails by one
# batch, so with a few large batches it never gets past a late row's ts.
BATCHES = 40

SOURCE, RUN1, RUN2 = "emu-1", "r-prc09-1", "r-prc09-2"


def parse(ts):
    """`ts` string to a UTC datetime. Replaces `Z` because Python 3.10 cannot parse it."""
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def fmt(dt):
    """UTC datetime to a `ts` string, millisecond precision, ending in `Z`."""
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def event(template, device_id, seq, ts, run_id):
    """One valid-events value: the late sample's readings, with this device, seq, ts and run."""
    e = dict(template, device_id=device_id, seq=seq, ts=fmt(ts))
    e.update(source_id=SOURCE, run_id=run_id, connection_id="c-0001", origin="live",
             replay_of=None, contract_version="4346cc5e5b88", aliases_applied=None)
    return e


def main():
    """Build the four keys' events, sort them by arrival time, number them, write the files.

    An event's arrival time is its ts plus how long it is held back. line_no is the
    arrival order, as in the valid-events contract.
    """
    late = json.loads((REPO / "emulator/sample-payloads/late-event.json").read_text())
    sent = []  # (arrival time, event)

    # pulse-dev-002: the late sample is seq 1104 at its own ts.
    base = parse(late["ts"])
    held = {1104: 6.5, 1115: 12.5}
    for seq in range(1095, 1131):
        ts = base + timedelta(seconds=seq - 1104)
        e = event(late, "pulse-dev-002", seq, ts, RUN1)
        sent.append((ts + timedelta(seconds=held.get(seq, 0)), e))
    dup_ts = base + timedelta(seconds=1120 - 1104)
    sent.append((dup_ts + timedelta(seconds=0.2), event(late, "pulse-dev-002", 1120, dup_ts, RUN1)))

    # pulse-dev-003: the dropout sample, 4813-4821 never sent.
    before, after = parse("2026-10-01T12:00:01.123Z"), parse("2026-10-01T12:00:11.431Z")
    for seq in range(4800, 4813):
        ts = before + timedelta(seconds=seq - 4812)
        sent.append((ts, event(late, "pulse-dev-003", seq, ts, RUN1)))
    for seq in range(4822, 4846):
        ts = after + timedelta(seconds=seq - 4822)
        sent.append((ts, event(late, "pulse-dev-003", seq, ts, RUN1)))

    # pulse-dev-001: clean in run 1, then run 2 restarts at seq 1.
    start = parse("2026-10-01T11:59:45.050Z")
    for i, seq in enumerate(range(3000, 3040)):
        ts = start + timedelta(seconds=i)
        sent.append((ts, event(late, "pulse-dev-001", seq, ts, RUN1)))
    start2 = start + timedelta(seconds=40.5)
    for seq in range(1, 16):
        ts = start2 + timedelta(seconds=seq - 1)
        sent.append((ts, event(late, "pulse-dev-001", seq, ts, RUN2)))

    sent.sort(key=lambda p: p[0])
    lines = []
    for n, (arrived, e) in enumerate(sent, start=1):
        e["line_no"] = n
        e["ingested_at"] = fmt(arrived)
        e["validated_at"] = fmt(arrived + timedelta(milliseconds=3))
        lines.append(json.dumps(e))

    OUT.mkdir(exist_ok=True)
    (OUT / "arrivals.jsonl").write_text("\n".join(lines) + "\n")
    bdir = OUT / "batches"
    bdir.mkdir(exist_ok=True)
    for old in bdir.glob("*.jsonl"):
        old.unlink()
    size = -(-len(lines) // BATCHES)
    t0 = 1_700_000_000
    for b in range(BATCHES):
        path = bdir / f"batch-{b:03d}.jsonl"
        path.write_text("\n".join(lines[b * size:(b + 1) * size]) + "\n")
        os.utime(path, (t0 + b, t0 + b))  # Spark's file source orders by modification time

    k2 = [SOURCE, RUN1, "pulse-dev-002"]
    k3 = [SOURCE, RUN1, "pulse-dev-003"]
    expected = {
        "events": len(lines),
        # past the bound: kept and flagged
        "late": [k2 + [1115]],
        # held 6.5 s, inside the bound: kept, not flagged, and no gap for it
        "out_of_order_not_late": [k2 + [1104]],
        "duplicates": [k2 + [1120]],
        # 1115 is reported as a gap first (its 12.5 s delay is past the bound), then filled
        "gaps": [k2 + [1115, 1115], k3 + [4813, 4821]],
        "gap_fills": [k2 + [1115]],
    }
    (OUT / "expected.json").write_text(json.dumps(expected, indent=2) + "\n")
    print(f"{len(lines)} events -> {OUT / 'arrivals.jsonl'}, {BATCHES} batches, expected.json")


if __name__ == "__main__":
    main()

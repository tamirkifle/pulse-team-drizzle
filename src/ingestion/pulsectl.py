#!/usr/bin/env python3
"""
pulsectl - operator commands for Pulse (Ingestion pod).

  pulsectl run start --profile soak-200 [--timeout 30]

Starts a run (ING-09, contracts/raw-events.md#runs): calls the emulator's
POST /profile, then waits for the connector's run_started in ingest-ledger and
prints the new run_id. The connector finds the run in the stream and mints the
id; this command only starts it and reports it.

Exit codes: 0 run started, 1 no run_started in time, 2 bad usage, Kafka not
reachable, or the POST /profile call failed.
"""
import argparse, json, os, sys, time, urllib.request

EMU_HOST  = os.getenv("EMULATOR_HOST", "localhost")
CTRL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
LEDGER    = os.getenv("LEDGER_TOPIC", "ingest-ledger")
SOURCE_ID = os.getenv("SOURCE_ID", "emu-1")


def _consumer():
    from confluent_kafka import Consumer
    return Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"pulsectl-{os.getpid()}",
                     "enable.auto.commit": False})


def ledger_end():
    """The ingest-ledger offset after the last record now in the topic."""
    from confluent_kafka import TopicPartition
    c = _consumer()
    try:
        return c.get_watermark_offsets(TopicPartition(LEDGER, 0), timeout=10)[1]
    finally:
        c.close()


def ledger_from(offset, timeout_s):
    """Yield ingest-ledger records from offset on, until timeout_s passes."""
    from confluent_kafka import TopicPartition
    c = _consumer()
    try:
        c.assign([TopicPartition(LEDGER, 0, offset)])
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            msg = c.poll(0.5)
            if msg is None or msg.error():
                continue
            try:
                yield json.loads(msg.value())
            except ValueError:
                pass
    finally:
        c.close()


def post_profile(name):
    req = urllib.request.Request(f"http://{EMU_HOST}:{CTRL_PORT}/profile",
                                 json.dumps({"preset": name}).encode(),
                                 {"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        body = json.load(r)
    if not body.get("ok"):
        raise RuntimeError(f"emulator answered {body}")


def wait_for_run_started(records, source_id):
    """The first run_started for source_id found in the stream (cause seq_reset),
    or None. A restart_check run_started is a connector restart in the same
    window, not the run this POST started."""
    for rec in records:
        if (rec.get("event") == "run_started" and rec.get("source_id") == source_id
                and rec.get("cause") == "seq_reset"):
            return rec
    return None


def run_start(profile, timeout_s):
    try:
        offset = ledger_end()           # before the call, so the new run_started is after it
    except Exception as e:
        print(f"cannot read ingest-ledger at {BOOTSTRAP}: {e}; profile not changed", file=sys.stderr)
        return 2
    try:
        post_profile(profile)
    except Exception as e:
        print(f"POST /profile failed: {e}", file=sys.stderr)
        return 2
    try:
        rec = wait_for_run_started(ledger_from(offset, timeout_s), SOURCE_ID)
    except Exception as e:
        print(f"the profile was applied, but reading ingest-ledger failed: {e}; "
              f"check the connector log for run_started", file=sys.stderr)
        return 2
    if rec is None:
        print(f"no run_started within {timeout_s:g} s: is the connector running?", file=sys.stderr)
        return 1
    print(rec["run_id"])
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(prog="pulsectl")
    sub = ap.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run").add_subparsers(dest="action", required=True)
    start = run.add_parser("start", help="POST /profile and wait for the new run_id")
    start.add_argument("--profile", required=True, help="emulator preset, e.g. soak-200")
    # a profile change waits for the current pass, and a rate-0 profile was
    # followed by 10 s with no events (docs/emulator-behaviour.md)
    start.add_argument("--timeout", type=float, default=30.0, help="seconds to wait (default 30)")
    args = ap.parse_args(argv)
    return run_start(args.profile, args.timeout)


if __name__ == "__main__":
    sys.exit(main())

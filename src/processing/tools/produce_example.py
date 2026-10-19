"""Feed valid-events with the contract example, so Flink has input before the validator exists.

The example is read from docs/contracts/valid-events.md (the first ```json block), so
this script cannot drift from the contract. Keyed by device_id, as the contract says.

    python produce_example.py                      # host: localhost:29092, sends the example once
    python produce_example.py --count 5            # 5 events, seq and line_no counting up
    python produce_example.py --bootstrap kafka:9092   # from a container on the pulse network
"""
import argparse
import json
import pathlib
import re

from confluent_kafka import Producer

ROOT = pathlib.Path(__file__).resolve().parents[3]
CONTRACT = ROOT / "docs" / "contracts" / "valid-events.md"


def contract_example(path=CONTRACT):
    """Return the example event from the contract, as a dict.

    Reads the first ```json block in the contract's markdown, so the example is
    never copied into this script and changes when the contract does.
    """
    match = re.search(r"```json\n(.*?)```", path.read_text(encoding="utf-8"), re.S)
    if not match:
        raise SystemExit(f"no ```json example block in {path}")
    return json.loads(match.group(1))


def events(example, count):
    """Yield `count` copies of the example, with seq and line_no counting up from it.

    Everything else stays the same, so the events differ only where a real device
    stream would: one more seq and one more line each time.
    """
    for i in range(count):
        yield dict(example, seq=example["seq"] + i, line_no=example["line_no"] + i)


def main():
    """Send the events to Kafka, keyed by device_id, and fail if any is not delivered.

    --bootstrap defaults to the host listener (localhost:29092). From a container on
    the pulse network, pass kafka:9092 instead.
    """
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--topic", default="valid-events")
    ap.add_argument("--count", type=int, default=1)
    ap.add_argument("--contract", type=pathlib.Path, default=CONTRACT)
    args = ap.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap})
    for event in events(contract_example(args.contract), args.count):
        producer.produce(args.topic, key=event["device_id"], value=json.dumps(event))
    # produce() only queues; flush() waits up to 10 s and returns how many are still queued.
    left = producer.flush(10)
    if left:
        raise SystemExit(f"{left} events not delivered to {args.bootstrap}")
    print(f"sent {args.count} event(s) to {args.topic} on {args.bootstrap}")


if __name__ == "__main__":
    main()

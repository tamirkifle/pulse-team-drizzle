#!/usr/bin/env python3
"""
Pulse validator - Ingestion pod (ING-04).

Reads raw-events, applies emulator/schema.json, and writes every line on to
valid-events or dlq-events. Processing never has to defend against malformed
input, and nothing is ever dropped silently.

Contracts: docs/contracts/valid-events.md, docs/contracts/dlq-events.md,
docs/contracts/metrics.md (ING-07, served on :8000/metrics)

Design rules, in the order they constrain the code:

  1. Validation is exactly schema.json. No extra rules live here: the ranges,
     the patterns and additionalProperties:false are the contract, and
     contract_version pins which revision of the file passed the line.
  2. Every failure for a line goes in `detail`, not just the first, because a
     renamed field fails twice (missing_field + unknown_field) and that double
     failure is how schema drift is recognised.
  3. The raw key is reused unchanged, so a device's events stay in one
     partition all the way through the pipeline.
  4. Offsets are committed only after the produced records are flushed. A crash
     therefore re-validates, it never loses a line.

Not here, and why: the alias map (replay only - ING-06) and the ingest sink
into Postgres (ING-05). See README.md.
"""
import base64, hashlib, json, os, pathlib, signal, sys, threading, time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from connector import device_of, iso_ms   # the same byte scan raw-events keyed on
from prometheus_client import Counter
from pulse_metrics import delay_histogram, observe_delay, registry, serve

BOOTSTRAP   = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
RAW_TOPIC   = os.getenv("RAW_TOPIC", "raw-events")
VALID_TOPIC = os.getenv("VALID_TOPIC", "valid-events")
DLQ_TOPIC   = os.getenv("DLQ_TOPIC", "dlq-events")
GROUP_ID    = os.getenv("GROUP_ID", "pulse-validator")



def _find_schema():
    """emulator/schema.json in the repo; in the image it is mounted at /app."""
    for d in pathlib.Path(__file__).resolve().parents:
        p = d / "emulator" / "schema.json"
        if p.exists():
            return str(p)
    return "/app/schema.json"


SCHEMA_PATH = os.getenv("SCHEMA_PATH") or _find_schema()

COMMIT_EVERY_N = int(os.getenv("COMMIT_EVERY_N", "500"))
COMMIT_EVERY_S = float(os.getenv("COMMIT_EVERY_S", "2"))

STATS = {"valid": 0, "dlq": 0, "delivery_errors": 0}
_STOP = threading.Event()

# data-dictionary.md#values, in the order the table lists them. The order is the
# tie-break for which failure becomes reason_code: a renamed field must report
# missing_field, not unknown_field.
CODE_ORDER = ["malformed_json", "not_object", "missing_field", "unknown_field",
              "wrong_type", "out_of_range", "bad_pattern"]

# contracts/metrics.md. Every label value exists from the start, so a panel
# shows 0 rather than No data.
REG    = registry()
EVENTS = Counter("pulse_validator_events", "Lines validated, by result", ["result"], registry=REG)
DLQ    = Counter("pulse_validator_dlq", "Lines sent to dlq-events, by reason_code",
                 ["reason_code"], registry=REG)
VALIDATE_DELAY = delay_histogram(REG, "validate")  # validated_at - ingested_at
for _r in ("valid", "dlq"):
    EVENTS.labels(result=_r)
for _c in CODE_ORDER:
    DLQ.labels(reason_code=_c)


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def load_schema(path=None):
    """(schema, contract_version). The version is what pins the ranges applied."""
    raw = pathlib.Path(path or SCHEMA_PATH).read_bytes()
    return json.loads(raw), hashlib.sha256(raw).hexdigest()[:12]


def reason_of(err):
    """A jsonschema error to one of the seven contract reason codes."""
    v = err.validator
    if v == "required":
        return "missing_field"
    if v == "additionalProperties":
        return "unknown_field"
    if v == "type":
        # a root type failure is the whole value not being an object; anywhere
        # else it is one field with the wrong type
        return "not_object" if not err.absolute_path else "wrong_type"
    if v in ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf"):
        return "out_of_range"
    # enum has no code of its own; a bad `activity` is the same shape of failure
    # as a bad pattern - a string outside its allowed set. Open question in README.
    if v in ("pattern", "enum", "format"):
        return "bad_pattern"
    return "wrong_type"


def rule_of(err):
    """A JSON pointer to the failed rule in schema.json."""
    return "/" + "/".join(str(p) for p in err.absolute_schema_path)


def failures(line: bytes, validator):
    """(obj, detail). obj is None when the line did not parse as JSON."""
    try:
        obj = json.loads(line)
    except ValueError as e:
        return None, [{"reason_code": "malformed_json", "rule": "json", "message": str(e)}]
    detail = [{"reason_code": reason_of(e), "rule": rule_of(e), "message": e.message}
              for e in validator.iter_errors(obj)]
    detail.sort(key=lambda d: (CODE_ORDER.index(d["reason_code"]), d["rule"], d["message"]))
    return obj, detail


def envelope(headers):
    """The raw-events header set, decoded. Absent nullable headers stay None."""
    h = {k: (v.decode() if isinstance(v, bytes) else v) for k, v in (headers or [])}
    return {"source_id": h.get("source_id"), "run_id": h.get("run_id"),
            "connection_id": h.get("connection_id"),
            "line_no": int(h["line_no"]) if h.get("line_no") is not None else None,
            "ingested_at": h.get("ingested_at"), "origin": h.get("origin"),
            "replay_of": h.get("replay_of"), "flags": h.get("flags")}


def valid_record(obj, env, contract_version, now=None):
    rec = dict(obj)
    rec.update({k: env[k] for k in ("source_id", "run_id", "connection_id",
                                    "line_no", "ingested_at", "origin", "replay_of")})
    rec["validated_at"] = iso_ms(now)
    rec["contract_version"] = contract_version
    rec["aliases_applied"] = None       # the alias map is ING-06's replay path
    return rec


def dlq_record(line, obj, detail, env, contract_version, now=None):
    dev = obj.get("device_id") if isinstance(obj, dict) else None
    if not isinstance(dev, str):
        dev = device_of(line)           # the id survives in the bytes of a broken line
    seq = obj.get("seq") if isinstance(obj, dict) else None
    rec = {"dlq_id": "%s:%s:%s" % (env["source_id"], env["connection_id"], env["line_no"]),
           "raw_line": line.decode("utf-8", "replace"),
           "raw_line_b64": base64.b64encode(line).decode(),
           "reason_code": detail[0]["reason_code"],
           "rule": detail[0]["rule"],
           "detail": detail,
           "device_id": dev,
           "seq": seq if isinstance(seq, int) else None}
    rec.update({k: env[k] for k in ("source_id", "run_id", "connection_id", "line_no",
                                    "ingested_at", "origin", "replay_of", "flags")})
    rec["validated_at"] = iso_ms(now)
    rec["contract_version"] = contract_version
    return rec


def _delivery_report(err, msg):
    if err is not None:
        STATS["delivery_errors"] += 1
        log(f"delivery failed on {msg.topic()}: {err}")


def clients():
    from confluent_kafka import Consumer, KafkaException, Producer
    p = Producer({"bootstrap.servers": BOOTSTRAP,
                  "linger.ms": 5,
                  "acks": "all",
                  "enable.idempotence": True,
                  "client.id": f"pulse-validator-{os.getpid()}",
                  "on_delivery": _delivery_report})
    for attempt in range(30):
        try:
            p.list_topics(timeout=3)
            break
        except KafkaException as e:
            log(f"kafka not ready ({e}); retry {attempt+1}/30")
            time.sleep(2)
    else:
        sys.exit("could not reach Kafka at " + BOOTSTRAP)
    c = Consumer({"bootstrap.servers": BOOTSTRAP,
                  "group.id": GROUP_ID,
                  "auto.offset.reset": "earliest",
                  "enable.auto.commit": False})
    c.subscribe([RAW_TOPIC])
    return c, p


def handle(p, msg, validator, contract_version):
    line = msg.value()
    env = envelope(msg.headers())
    obj, detail = failures(line, validator)
    now = time.time()                   # one clock read for validated_at and the delay
    if detail:
        rec, topic, counter = dlq_record(line, obj, detail, env, contract_version, now), DLQ_TOPIC, "dlq"
    else:
        rec, topic, counter = valid_record(obj, env, contract_version, now), VALID_TOPIC, "valid"
    p.produce(topic, key=msg.key(), value=json.dumps(rec).encode())
    STATS[counter] += 1
    EVENTS.labels(result=counter).inc()   # after produce: a BufferError counts nothing
    if detail:
        DLQ.labels(reason_code=rec["reason_code"]).inc()
    # Replayed lines are left out: if ING-06 keeps the first pass's ingested_at,
    # the delay is the time the line sat in the DLQ, not this stage's time.
    if env["origin"] != "dlq_replay":
        observe_delay(VALIDATE_DELAY, now, env["ingested_at"])


def run(c, p, validator, contract_version):
    pending, last_commit = 0, time.time()
    while not _STOP.is_set():
        msg = c.poll(1.0)
        now = time.time()
        if msg is not None and msg.error() is None:
            handle(p, msg, validator, contract_version)
            pending += 1
        elif msg is not None:
            log(f"consumer error: {msg.error()}")
        p.poll(0)
        if pending and (pending >= COMMIT_EVERY_N or now - last_commit >= COMMIT_EVERY_S):
            p.flush(10)                 # never commit an offset whose output is
            c.commit(asynchronous=False)  # still sitting in the producer queue
            pending, last_commit = 0, now
    if pending:
        p.flush(10)
        c.commit(asynchronous=False)


def _on_signal(signum, frame_):
    _STOP.set()


def main():
    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)
    serve(REG)                          # first: /metrics answers while Kafka comes up
    from jsonschema import Draft7Validator
    schema, contract_version = load_schema()
    log(f"schema={SCHEMA_PATH} contract_version={contract_version} -> {BOOTSTRAP}")
    log(f"group={GROUP_ID} {RAW_TOPIC} -> {VALID_TOPIC} | {DLQ_TOPIC}")
    c, p = clients()
    try:
        run(c, p, Draft7Validator(schema), contract_version)
    finally:
        p.flush(5)
        c.close()
        log(f"stopped {STATS}")


if __name__ == "__main__":
    main()

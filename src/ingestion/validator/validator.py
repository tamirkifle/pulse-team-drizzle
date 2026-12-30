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

  5. The alias map (aliases.json, ING-06) applies only to replayed lines
     (origin=dlq_replay). It is re-read when the file changes, so the F1 fix
     needs no restart. Live lines are never mapped (stretch goal S1).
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
# src/ingestion/validator/aliases.json; in the image its folder is mounted read-only
ALIASES_PATH = os.getenv("ALIASES_PATH") or str(pathlib.Path(__file__).resolve().parent / "aliases.json")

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


class AliasMap:
    """The versioned alias map, aliases.json (valid-events.md#rules):
    {"version": n, "aliases": {"<renamed field>": "<schema name>"}}.

    current() stats the file and reloads it when it changed, so the operator's
    edit applies to the next replayed line. A file that cannot be read keeps the
    previous map, and a missing one is the empty map: the alias file must never
    stop live validation."""

    def __init__(self, path):
        self.path = path
        self.version, self.aliases = 0, {}
        self._sig = None

    def current(self):
        try:
            st = os.stat(self.path)
            sig = (st.st_mtime_ns, st.st_size, st.st_ino)
        except FileNotFoundError:
            sig = "missing"
        if sig != self._sig:
            self._sig = sig
            self._load(sig)
        return self.version, self.aliases

    def _load(self, sig):
        if sig == "missing":
            self.version, self.aliases = 0, {}
            log(f"no alias map at {self.path}; replayed lines are not mapped")
            return
        try:
            doc = json.loads(pathlib.Path(self.path).read_bytes())
            version, aliases = doc["version"], doc["aliases"]
            if (isinstance(version, bool) or not isinstance(version, int) or version < 0
                    or not isinstance(aliases, dict)
                    or not all(isinstance(k, str) and isinstance(v, str) for k, v in aliases.items())):
                raise ValueError('expected {"version": <int >= 0>, "aliases": {<str>: <str>}}')
        except (OSError, ValueError, KeyError, TypeError) as e:
            log(f"ERROR alias map {self.path} not loaded ({e}); keeping version {self.version}")
            return
        self.version, self.aliases = version, dict(aliases)
        log(f"alias map version {version} loaded: {self.aliases or 'no aliases'}")


ALIASES = AliasMap(ALIASES_PATH)        # read on the first replayed line, not at import


def apply_aliases(obj, aliases):
    """(obj, applied). Renames each known field to its schema name, unless the
    schema name is already there (then the line fails as it is). One step only:
    every check is against the line as received, so {"a": "b", "b": "c"} never
    chains a to c. applied is the sorted schema names filled in, or None."""
    if not aliases or not isinstance(obj, dict):
        return obj, None
    out, applied = dict(obj), []
    for old, new in aliases.items():
        if old in obj and new not in obj and new not in out:
            out[new] = out.pop(old)
            applied.append(new)
    return out, sorted(applied) or None


def check(line: bytes, validator, aliases=None):
    """(obj, detail, applied). obj is None when the line did not parse as JSON;
    otherwise it is the object after the alias step. aliases is None for a live line."""
    try:
        obj = json.loads(line)
    except ValueError as e:
        return None, [{"reason_code": "malformed_json", "rule": "json", "message": str(e)}], None
    obj, applied = apply_aliases(obj, aliases)
    detail = [{"reason_code": reason_of(e), "rule": rule_of(e), "message": e.message}
              for e in validator.iter_errors(obj)]
    detail.sort(key=lambda d: (CODE_ORDER.index(d["reason_code"]), d["rule"], d["message"]))
    return obj, detail, applied


def failures(line: bytes, validator):
    """(obj, detail) with no alias step: a live line."""
    obj, detail, _ = check(line, validator)
    return obj, detail


def envelope(headers):
    """The raw-events header set, decoded. Absent nullable headers stay None."""
    h = {k: (v.decode() if isinstance(v, bytes) else v) for k, v in (headers or [])}
    return {"source_id": h.get("source_id"), "run_id": h.get("run_id"),
            "connection_id": h.get("connection_id"),
            "line_no": int(h["line_no"]) if h.get("line_no") is not None else None,
            "ingested_at": h.get("ingested_at"), "origin": h.get("origin"),
            "replay_of": h.get("replay_of"), "flags": h.get("flags")}


def valid_record(obj, env, contract_version, now=None, aliases_applied=None):
    rec = dict(obj)
    rec.update({k: env[k] for k in ("source_id", "run_id", "connection_id",
                                    "line_no", "ingested_at", "origin", "replay_of")})
    rec["validated_at"] = iso_ms(now)
    rec["contract_version"] = contract_version
    rec["aliases_applied"] = aliases_applied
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


def handle(p, msg, validator, contract_version, aliases=None):
    line = msg.value()
    env = envelope(msg.headers())
    version, mapping = 0, None
    if env["origin"] == "dlq_replay":
        version, mapping = (aliases or ALIASES).current()
    obj, detail, applied = check(line, validator, mapping)
    if applied:                         # valid-events.md: "+a<n>" names the map version
        contract_version = f"{contract_version}+a{version}"
    now = time.time()                   # one clock read for validated_at and the delay
    if detail:                          # raw_line keeps the original bytes, never the mapped object
        rec, topic, counter = dlq_record(line, obj, detail, env, contract_version, now), DLQ_TOPIC, "dlq"
    else:
        rec, topic, counter = (valid_record(obj, env, contract_version, now, applied),
                               VALID_TOPIC, "valid")
    p.produce(topic, key=msg.key(), value=json.dumps(rec).encode())
    STATS[counter] += 1
    EVENTS.labels(result=counter).inc()   # after produce: a BufferError counts nothing
    if detail:
        DLQ.labels(reason_code=rec["reason_code"]).inc()
    # Replayed lines are left out: a replay keeps the first pass's ingested_at,
    # so the delay is the time the line sat in the DLQ, not this stage's time.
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
    ALIASES.current()                   # log the alias map at startup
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

#!/usr/bin/env python3
"""
Pulse TCP connector - PLACEHOLDER for the Ingestion pod.

Owner: Ingestion (Chih-Liang). This stub exists so the rest of the stack has
something to build against; replace the marked sections.

Design rules it already follows, which should survive any rewrite:

  1. It never parses JSON on the socket thread. The emulator silently evicts a
     reader that falls behind - the socket stays open and data just stops - so
     the reader must do the minimum possible work per line.
  2. Every connect and disconnect is written to ingest-ledger, so a seq gap can
     later be attributed to our downtime rather than to a source dropout.
  3. Raw lines go to raw-events unmutated, so a wrong validation rule can be
     fixed and replayed instead of losing the window.

Black-box: speaks only TCP 9000 and HTTP 9001. Never reads emulator.py.
"""
import json, os, socket, sys, threading, time, uuid, urllib.request

EMU_HOST  = os.getenv("EMULATOR_HOST", "localhost")
DATA_PORT = int(os.getenv("EMULATOR_DATA_PORT", "9000"))
CTRL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "raw-events")
LEDGER    = os.getenv("LEDGER_TOPIC", "ingest-ledger")

RUN_ID = os.getenv("RUN_ID") or uuid.uuid4().hex[:12]   # identity is (source, run, device, seq):
                                                        # see docs/architecture/README.md#decisions

def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def producer():
    from confluent_kafka import Producer, KafkaException
    p = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "linger.ms": 20,            # small batches: throughput without hurting p95
        "acks": 1,
        "enable.idempotence": False,
        "queue.buffering.max.messages": 200000,
        "client.id": f"pulse-connector-{RUN_ID}",
    })
    for attempt in range(30):
        try:
            p.list_topics(timeout=3)
            return p
        except KafkaException as e:
            log(f"kafka not ready ({e}); retry {attempt+1}/30")
            time.sleep(2)
    sys.exit("could not reach Kafka at " + BOOTSTRAP)


def send(p, topic, key, value):
    """Produce without ever blocking the socket thread."""
    if not isinstance(value, bytes):
        value = json.dumps(value).encode()
    try:
        p.produce(topic, key=None if key is None else str(key).encode(), value=value)
    except BufferError:
        # local queue full: drain once, then drop rather than stall the reader,
        # because stalling is what gets us evicted by the emulator
        p.poll(0.2)
        try:
            p.produce(topic, key=None if key is None else str(key).encode(), value=value)
        except BufferError:
            log("WARNING producer queue full, dropped a line")
    p.poll(0)


def ledger(p, event, **fields):
    send(p, LEDGER, RUN_ID, {
        "run_id": RUN_ID, "event": event,
        "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "Z", **fields})


def device_of(line: bytes):
    """Cheap partition key without a full JSON parse. Keeps the reader thin."""
    i = line.find(b'"device_id"')
    if i < 0:
        return None
    j = line.find(b'"', line.find(b":", i) + 1)
    k = line.find(b'"', j + 1)
    return line[j+1:k].decode("utf-8", "replace") if j > 0 and k > j else None


def run():
    p = producer()
    log(f"run_id={RUN_ID}  ->  {BOOTSTRAP}  topics={RAW_TOPIC},{LEDGER}")
    ledger(p, "connector_started", bootstrap=BOOTSTRAP)

    while True:
        try:
            s = socket.create_connection((EMU_HOST, DATA_PORT), timeout=5)
            s.settimeout(1.0)
            log(f"connected to {EMU_HOST}:{DATA_PORT}")
            ledger(p, "stream_connected")
            buf = b""
            last = time.time()
            while True:
                try:
                    chunk = s.recv(1 << 16)
                    if not chunk:
                        raise ConnectionError("socket closed by server")
                    last = time.time()
                    buf += chunk
                    while b"\n" in buf:
                        line, buf = buf.split(b"\n", 1)
                        line = line.strip()
                        if line:
                            # TODO(ingestion): envelope + schema version header
                            send(p, RAW_TOPIC, device_of(line), line)
                except socket.timeout:
                    # Silent eviction: socket open, no bytes. Treat a long gap as
                    # a disconnect and reconnect, rather than waiting forever.
                    if time.time() - last > 15:
                        raise ConnectionError("no data for 15s - likely evicted")
        except Exception as e:
            log(f"disconnected: {e}")
            ledger(p, "stream_disconnected", reason=str(e))
            try: s.close()
            except Exception: pass
            time.sleep(2)


if __name__ == "__main__":
    try:
        run()
    except KeyboardInterrupt:
        log("stopped")

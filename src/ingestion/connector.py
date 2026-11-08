#!/usr/bin/env python3
"""
Pulse TCP connector - Ingestion pod (ING-02).

Owner: the Ingestion pod. Produces every line read from the emulator to
raw-events, unmutated, with the contract's headers, and records its own
connection life in ingest-ledger.

Contracts: docs/contracts/raw-events.md, docs/contracts/ingest-ledger.md
Runs (ING-09): runs.py finds each run in the stream and mints its run_id.
Metrics (ING-07): docs/contracts/metrics.md, served on :8000/metrics.
Watchdog and gaps (ING-03): watchdog.py polls /status and spots an eviction;
gaps.py works out what each reconnect missed, for the ledger's `gap` record.

Design rules, in the order they constrain the code:

  1. It never parses JSON on the socket thread. The emulator silently evicts a
     reader that falls behind - the socket stays open and data just stops - so
     the reader must do the minimum possible work per line.
  2. Every connect and disconnect is written to ingest-ledger, so a seq gap can
     later be attributed to our downtime rather than to a source dropout.
  3. Raw lines go to raw-events unmutated, so a wrong validation rule can be
     fixed and replayed instead of losing the window. All metadata travels as
     Kafka headers: schema.json is additionalProperties:false, so a line with
     anything added to it is no longer a valid event.

Black-box: speaks only TCP 9000 and HTTP 9001. Never reads emulator.py.
"""
import json, os, signal, socket, sys, threading, time, uuid, urllib.request
from prometheus_client import Counter, Gauge
from gaps import GapWindow
from pulse_metrics import delay_histogram, epoch_of, observe_delay, registry, serve
from runs import DEVICE_RE, RunTracker, scan
from watchdog import Watchdog

EMU_HOST  = os.getenv("EMULATOR_HOST", "localhost")
DATA_PORT = int(os.getenv("EMULATOR_DATA_PORT", "9000"))
CTRL_PORT = int(os.getenv("EMULATOR_CONTROL_PORT", "9001"))
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "raw-events")
LEDGER    = os.getenv("LEDGER_TOPIC", "ingest-ledger")

SOURCE_ID = os.getenv("SOURCE_ID", "emu-1")
ORIGIN    = "live"                          # ING-06's replay producer sets dlq_replay
INSTANCE  = uuid.uuid4().hex[:12]           # this process, for client.id only

MAX_LINE   = int(os.getenv("MAX_LINE_BYTES", str(64 * 1024)))
SILENCE_S  = float(os.getenv("SILENCE_TIMEOUT_S", "15"))
DROP_EVERY = 5.0                            # ingest-ledger holds a few records per run,
                                            # never one per event - so rate-limit drops
FULL_BACKOFF_S = 1.0                        # after a drop, drop at once for this long: never
                                            # a 0.2 s wait per line on a full queue
QUIET_S    = float(os.getenv("EVICT_QUIET_S", "2"))     # quiet this long + clients fell = evicted
GAP_WINDOW_S = float(os.getenv("GAP_WINDOW_S", "10"))   # late events arrive within 4-8 s
BACKOFF_MIN, BACKOFF_MAX = 0.5, 5.0         # reconnect backoff (T1.4)
TAIL_S, TAIL_MAX = 60, 20000                # raw-events tail read at start, per partition
# Test only (T1.7): SIGUSR2 drops the connection for TEST_DISCONNECT_S. Off unless set.
TEST_HOOKS = os.getenv("CONNECTOR_TEST_HOOKS") == "1"
TEST_DISCONNECT_S = float(os.getenv("TEST_DISCONNECT_S", "5"))
_MSG_TIMED_OUT = -192                       # confluent_kafka.KafkaError._MSG_TIMED_OUT

# Which run each line belongs to (contracts/raw-events.md#runs). Everything
# before the first run_started is warmup. main() restores it from the ledger.
TRACKER = RunTracker()

STATS = {"produced": 0, "dropped": 0, "delivery_errors": 0}
_STOP = threading.Event()
_last_drop = {"at": 0.0, "total": 0}
_full = {"until": 0.0}
WATCH = Watchdog()
_WATCH_WAKE = threading.Event()             # set at shutdown so the watchdog exits at once
_TEST_DISCONNECT = threading.Event()

# contracts/metrics.md. Every label value exists from the start, so a panel
# shows 0 rather than No data. evicted needs the /status watchdog (ING-03).
REASONS   = ("evicted", "silent", "source_closed", "source_stopped", "error")
REG       = registry()
LINES     = Counter("pulse_connector_lines", "Lines read from the source socket", registry=REG)
CONNECTED = Gauge("pulse_connector_connected", "1 while connected to the source", registry=REG)
RECONNECTS = Counter("pulse_connector_reconnects", "Lost source connections, by reason",
                     ["reason"], registry=REG)
DROPS     = Counter("pulse_connector_producer_drops", "Lines dropped on a full producer queue",
                    registry=REG)
INGEST_DELAY = delay_histogram(REG, "ingest")      # ingested_at - ts
for _r in REASONS:
    RECONNECTS.labels(reason=_r)


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def iso_ms(t=None):
    """ISO-8601 UTC with milliseconds, the convention every timestamp follows."""
    t = time.time() if t is None else t
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + ".%03dZ" % int(t % 1 * 1000)


def device_of(line: bytes):
    """Cheap partition key without a full JSON parse. Keeps the reader thin.

    Scans for the device id as text, so it also works on truncated JSON and on
    the emulator's garbage line, which carry the id without carrying a parseable
    "device_id" key.
    """
    m = DEVICE_RE.search(line)
    return m.group().decode() if m else None


def key_for(device):
    """(key, flags) per contracts/raw-events.md#key. No id means key `unknown`."""
    return (device.encode(), []) if device else (b"unknown", ["key_fallback"])


def frame(buf: bytes, overlong: bool = False):
    """Split buf on newlines. Returns (lines, remainder, overlong).

    `lines` are (bytes, flags) pairs. A line longer than MAX_LINE is emitted
    truncated with `oversize`; when its newline has not arrived yet, `overlong`
    stays True so the rest of that line is discarded instead of buffered. That
    is what bounds memory per connection.
    """
    out = []
    while True:
        i = buf.find(b"\n")
        if i < 0:
            break
        line, buf = buf[:i], buf[i + 1:]
        if overlong:                      # tail of a line already emitted truncated
            overlong = False
            continue
        if line.endswith(b"\r"):          # tolerate CRLF framing; nothing else is ours to touch
            line = line[:-1]
        if not line:
            continue
        out.append((line[:MAX_LINE], ["oversize"]) if len(line) > MAX_LINE else (line, []))
    if overlong:
        buf = b""
    elif len(buf) > MAX_LINE:             # a line still arriving is already too long
        out.append((buf[:MAX_LINE], ["oversize"]))
        buf, overlong = b"", True
    return out, buf, overlong


def silent_too_long(last_data_at, now, limit=None):
    """Backstop for silent eviction: the socket stays open and data just stops."""
    return (now - last_data_at) > (SILENCE_S if limit is None else limit)


def base_headers(connection_id):
    """The headers that do not change for the life of one connection."""
    return [("source_id", SOURCE_ID.encode()),
            ("connection_id", connection_id.encode()),
            ("origin", ORIGIN.encode())]


class Disconnect(ConnectionError):
    """A lost connection whose reason is known where it is raised. The reason is
    the ledger's `reason` code and the metrics label (connector_stopped and
    test_disconnect are not lost connections, so they are not counted)."""
    def __init__(self, message, reason, evicted_at=None):
        super().__init__(message)
        self.reason = reason
        self.evicted_at = evicted_at


def headers_for(base, run_id, line_no, flags=(), now=None):
    """Per-line headers. run_id is per line: a connection can span two runs.
    Nullable ones are omitted, never sent empty."""
    h = base + [("run_id", run_id.encode()), ("line_no", b"%d" % line_no),
                ("ingested_at", iso_ms(now).encode())]
    if flags:
        h.append(("flags", ",".join(flags).encode()))
    return h


def _delivery_report(err, msg):
    if err is not None:
        STATS["delivery_errors"] += 1
        # a raw line that expired in the queue (message.timeout.ms) is as lost as
        # one dropped on a full queue, so drops_total counts it too
        if msg.topic() == RAW_TOPIC and err.code() == _MSG_TIMED_OUT:
            _dropped()


def producer():
    from confluent_kafka import Producer, KafkaException
    p = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "linger.ms": 5,                 # contracts/raw-events.md#topic
        "acks": "all",                  # idempotence makes a retry safe, which keeps
        "enable.idempotence": True,     # the raw count M1 reconciles against honest
        "queue.buffering.max.messages": 200000,
        "client.id": f"pulse-connector-{INSTANCE}",
        "on_delivery": _delivery_report,
    })
    for attempt in range(30):
        try:
            p.list_topics(timeout=3)
            return p
        except KafkaException as e:
            log(f"kafka not ready ({e}); retry {attempt+1}/30")
            time.sleep(2)
    sys.exit("could not reach Kafka at " + BOOTSTRAP)


def _dropped():
    """Every drop site counts here, so the metric always equals drops_total."""
    STATS["dropped"] += 1
    DROPS.inc()


def send(p, topic, key, value, headers=None, line=True):
    """Produce without ever blocking the socket thread. line=False for ledger
    records: they are not lines, so they do not count in produced. A record we
    fail to produce, line or not, counts in dropped: drops_total must stay 0."""
    if not isinstance(value, bytes):
        value = json.dumps(value).encode()
    try:
        p.produce(topic, key=key, value=value, headers=headers)
    except BufferError:
        # local queue full: drain once, then drop rather than stall the reader,
        # because stalling is what gets us evicted by the emulator. Once that
        # failed, drop at once for FULL_BACKOFF_S instead of waiting per line.
        if time.time() >= _full["until"]:
            p.poll(0.2)
        try:
            p.produce(topic, key=key, value=value, headers=headers)
        except BufferError:
            _full["until"] = time.time() + FULL_BACKOFF_S
            _dropped()
            if not line:
                log(f"WARNING {topic} record dropped: producer queue full")
            p.poll(0)
            return False
    if line:
        STATS["produced"] += 1
    p.poll(0)
    return True


def ledger_record(event, connection_id=None, **fields):
    rec = {"event": event, "source_id": SOURCE_ID, "run_id": TRACKER.newest,
           "logged_at": iso_ms()}
    if connection_id:
        rec["connection_id"] = connection_id
    rec.update(fields)
    return rec


def ledger(p, event, connection_id=None, **fields):
    send(p, LEDGER, SOURCE_ID.encode(), ledger_record(event, connection_id, **fields), line=False)


def report_drops(p, now=None):
    """Rate-limited producer_drops, so a drop is never silent.

    Deliberately not through send(): send() raises BufferError exactly when this
    is called, so routing the report through it would recurse into the failure.
    """
    now = time.time() if now is None else now
    total = STATS["dropped"]
    if total == _last_drop["total"] or now - _last_drop["at"] < DROP_EVERY:
        return False
    rec = {"event": "producer_drops", "source_id": SOURCE_ID, "run_id": TRACKER.newest,
           "logged_at": iso_ms(now), "drops_total": total}
    log(f"WARNING producer queue full, dropped {total} lines so far")
    try:
        p.produce(LEDGER, key=SOURCE_ID.encode(), value=json.dumps(rec).encode())
    except Exception:
        return False                    # not marked as sent: the next call retries
    _last_drop["at"], _last_drop["total"] = now, total
    return True


BOUNDARY_TRIES, BOUNDARY_WAIT = 10, 0.1


def produce_reliably(p, rec, poll=True):
    """A ledger record that must not be lost (run_started, gap): retry on a full
    queue for up to about 1 s. They are rare, so the wait cannot build the backlog
    that gets us evicted. poll=False off the socket thread: delivery callbacks
    then only ever run on the socket thread."""
    value = json.dumps(rec).encode()
    for _ in range(BOUNDARY_TRIES):
        try:
            p.produce(LEDGER, key=SOURCE_ID.encode(), value=value)
        except BufferError:
            if poll:
                p.poll(BOUNDARY_WAIT)
            else:
                time.sleep(BOUNDARY_WAIT)
            continue
        if poll:
            p.poll(0)
        return True
    _dropped()
    log(f"ERROR {rec['event']} dropped: producer queue full for {BOUNDARY_TRIES * BOUNDARY_WAIT:g}s")
    return False


def write_run_started(p, start):
    """run_started is the only record of a run boundary: a restart restores from it."""
    rec = ledger_record("run_started", previous_run_id=start.previous_run_id,
                        first_ts=start.first_ts, first_device=start.first_device,
                        cause=start.cause)
    if produce_reliably(p, rec):
        log(f"run_started {start.run_id} (previous {start.previous_run_id}, {start.cause})")
        return True
    log(f"ERROR run_started {start.run_id} lost; a restart would restore {start.previous_run_id}")
    return False


def write_gaps(p, window, connection_id=None):
    """The gap record(s) for one reconnect, one per run. Reconciliation turns
    every seq in `missing` into O5, so a lost gap record would leave them all
    unexplained: written like run_started."""
    gaps = window.finalize(TRACKER.newest)
    for run_id, body in gaps.items():
        rec = ledger_record("gap", connection_id, **body)
        rec["run_id"] = run_id
        produce_reliably(p, rec)
        log(f"gap {run_id}: {body['missing_events']} missing on {body['devices_with_gap']} devices, "
            f"{body['devices_seq_restarted']} restarted, {body['devices_not_seen_again']} not seen again")
    return gaps


def handle_line(p, line, flags, base, line_no, window=None):
    """One raw line: find its run, write run_started first if it starts one,
    then produce it unchanged. Byte scans only; never parses JSON. During a
    reconnect's gap window it is also shown to the window (one append)."""
    device, seq, ts = scan(line)
    run_id, start = TRACKER.assign(device, seq, ts)
    if start:
        write_run_started(p, start)
    key, kflags = key_for(device)
    now = time.time()                   # one clock read for the header and the delay
    send(p, RAW_TOPIC, key, line, headers_for(base, run_id, line_no, flags + kflags, now))
    if ts:
        observe_delay(INGEST_DELAY, now, ts)
    if window is not None:
        window.observe(device, run_id, seq, ts, now)


def source_status(timeout=2.0):
    """Best-effort run context for connector_started. Never fatal."""
    try:
        url = f"http://{EMU_HOST}:{CTRL_PORT}/status"
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.load(r)
    except Exception:
        return {}


def disconnect_reason(e, status=None):
    """The metrics `reason` for a lost connection. A POST /stop closes our socket
    like any server close, so /status decides source_stopped. Called after the
    connection is gone, never on the read path."""
    if isinstance(e, Disconnect):
        reason = e.reason
        if reason in ("evicted", "connector_stopped", "test_disconnect"):
            return reason               # known for sure: no /status call
    elif isinstance(e, (ConnectionResetError, BrokenPipeError)):
        reason = "source_closed"
    else:
        reason = "error"
    # 0.5 s, not source_status's 2 s: this delays the reconnect, and a SIGTERM in it
    # eats into the 5 + 2 s flush that main() fits inside Compose's stop grace
    st = status() if status else source_status(timeout=0.5)
    return "source_stopped" if st.get("running") is False else reason


def last_run_started(records, source_id):
    """(run_id, first_ts) of the last run_started for this source, or warmup."""
    found = ("warmup", None)
    for rec in records:
        if rec.get("event") == "run_started" and rec.get("source_id") == source_id:
            found = (rec["run_id"], rec.get("first_ts"))
    return found


def read_ledger(timeout_s=10.0, consumer=None):
    """Every ingest-ledger record now in the topic (1 partition, 24 h).

    Read once at start, from the beginning to the end as it is now. Never
    commits offsets. An unreadable record is skipped. Raises if the end is not
    reached in time: a partial ledger could restore warmup mid-run, so the
    connector exits and the restart policy tries again.
    """
    from confluent_kafka import TopicPartition
    c = consumer
    if c is None:
        from confluent_kafka import Consumer
        c = Consumer({"bootstrap.servers": BOOTSTRAP,
                      "group.id": f"pulse-connector-restore-{INSTANCE}",
                      "enable.auto.commit": False})
    out = []
    try:
        low, high = c.get_watermark_offsets(TopicPartition(LEDGER, 0), timeout=timeout_s)
        if high <= low:
            return out
        c.assign([TopicPartition(LEDGER, 0, low)])
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            msg = c.poll(0.5)
            if msg is None or msg.error():
                continue
            try:
                out.append(json.loads(msg.value()))
            except ValueError:
                pass
            if msg.offset() >= high - 1:
                break
        else:
            raise RuntimeError(f"read only {len(out)} ingest-ledger records of {high - low} "
                               f"in {timeout_s:g}s; not restoring from a partial ledger")
    finally:
        c.close()
    return out


def control_record(limit=1000, timeout=2.0):
    """The emulator's control record entries; None if it does not answer."""
    try:
        url = f"http://{EMU_HOST}:{CTRL_PORT}/control-record?limit={limit}"
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.load(r).get("entries", [])
    except Exception:
        return None


def control_record_when_up(fetch=control_record, wait=None, every=2.0):
    """The control record, retried until the emulator answers.

    After a restart it is the only way to see a profile change or an emulator
    restart made while we were down, and we cannot read data without the
    emulator anyway. Returns [] only if the connector is told to stop.
    """
    wait = _STOP.wait if wait is None else wait
    warned = False
    while True:
        entries = fetch()
        if entries is not None:
            return entries
        if not warned:
            log(f"control record not answering at {EMU_HOST}:{CTRL_PORT}; retrying every {every:g}s")
            warned = True
        if wait(every):
            return []


def latest_profile_ts(entries):
    """ts of the newest profile change in the control record, or None."""
    times = [e.get("ts") for e in entries
             if e.get("kind") == "control" and e.get("scenario") == "profile" and e.get("ts")]
    return max(times) if times else None


def profile_changed_since(entries, first_ts):
    """True if a profile change came after the run started at first_ts.

    Never for warmup (first_ts None): the emulator logs a profile entry at its
    own launch, and that does not start a run.
    """
    latest = latest_profile_ts(entries)
    return bool(first_ts and latest and latest > first_ts)


def restore_run(ledger_records, control_entries):
    """Set TRACKER to the run this source was in before a restart. Returns the
    ts of a profile change made while we were down (announce() then starts a
    restart_check run), or None. Writes nothing."""
    global TRACKER
    TRACKER = RunTracker(*last_run_started(ledger_records, SOURCE_ID))
    log(f"restored run {TRACKER.newest} (started {TRACKER.newest_first_ts})")
    if profile_changed_since(control_entries, TRACKER.newest_first_ts):
        return latest_profile_ts(control_entries)
    return None


def announce(p, restart_check_ts=None):
    """connector_started first, in the restored run: it closes the interval a
    crashed process left open (ingest-ledger contract). Then, if the profile
    changed while we were down, the restart_check run_started."""
    st = source_status()
    ledger(p, "connector_started", bootstrap=BOOTSTRAP,
           **{k: st[k] for k in ("profile", "seed", "device_count") if k in st})
    if restart_check_ts:
        write_run_started(p, TRACKER.force_new_run("restart_check", first_ts=restart_check_ts))


def read_raw_tail(timeout_s=10.0, consumer=None):
    """Where each device stood in raw-events before this process started, for
    the first gap after a restart (ingest-ledger: the interval starts at the last
    line of the source in raw-events).

    Reads each partition from TAIL_S before now, or its last TAIL_MAX records if
    nothing is that recent. Live lines of this source only: a DLQ replay keeps
    its original ingested_at and seq, and it is not a line of the stream. Returns ({(device, run): (seq, ts)} with the highest seq,
    newest ingested_at as epoch seconds or None)."""
    from confluent_kafka import TopicPartition
    c = consumer
    if c is None:
        from confluent_kafka import Consumer
        c = Consumer({"bootstrap.servers": BOOTSTRAP,
                      "group.id": f"pulse-connector-tail-{INSTANCE}",
                      "enable.auto.commit": False})
    best, newest = {}, None
    try:
        parts = sorted(c.list_topics(RAW_TOPIC, timeout=timeout_s).topics[RAW_TOPIC].partitions)
        since = int((time.time() - TAIL_S) * 1000)
        found = c.offsets_for_times([TopicPartition(RAW_TOPIC, n, since) for n in parts],
                                    timeout=timeout_s)
        assign, ends = [], {}
        for tp in found:
            low, high = c.get_watermark_offsets(TopicPartition(RAW_TOPIC, tp.partition),
                                                timeout=timeout_s)
            if high <= low:
                continue
            start = tp.offset if tp.offset >= 0 else max(low, high - TAIL_MAX)
            assign.append(TopicPartition(RAW_TOPIC, tp.partition, start))
            ends[tp.partition] = high - 1
        if not assign:
            return best, newest
        c.assign(assign)
        deadline, done = time.time() + timeout_s, set()
        while len(done) < len(ends) and time.time() < deadline:
            msg = c.poll(0.5)
            if msg is None or msg.error():
                continue
            if msg.offset() >= ends[msg.partition()]:
                done.add(msg.partition())
            h = {k: v for k, v in (msg.headers() or [])}
            if h.get("source_id") != SOURCE_ID.encode() or h.get("origin") != b"live":
                continue
            device, seq, ts = scan(msg.value() or b"")
            run_id = (h.get("run_id") or b"").decode()
            if device and seq is not None and ts and run_id:
                old = best.get((device, run_id))
                if old is None or seq > old[0]:
                    best[(device, run_id)] = (seq, ts)
            at = epoch_of(h.get("ingested_at"))
            if at is not None and (newest is None or at > newest):
                newest = at
        if len(done) < len(ends):
            log(f"WARNING raw-events tail read stopped short after {timeout_s:g}s; "
                f"the first gap may miss devices")
    finally:
        c.close()
    return best, newest


def resume_from_tail(tail, ledger_records, seed=True):
    """The outage this process starts in: devices from the raw-events tail in the
    restored run, starting when the last process stopped. None when there is
    nothing to compare against (fresh volumes, warmup with no data).

    seed=False when a restart_check run was started: those devices are then on
    the old run and the gap reports them as restarted."""
    best, newest = tail
    run_id = TRACKER.newest
    before = {}
    for (device, r), (seq, ts) in best.items():
        if r != run_id:
            continue
        before[device] = (r, seq)
        if seed:
            TRACKER.seed(device, r, seq, ts)
    if not before or newest is None:
        return None
    start = newest
    # a clean stop wrote stream_disconnected after its last line: start there
    for rec in reversed(ledger_records):
        if rec.get("source_id") != SOURCE_ID:
            continue
        if rec.get("event") == "stream_disconnected":
            at = epoch_of(rec.get("disconnected_at"))
            if at is not None and at >= newest:
                start = at
        if rec.get("event") in ("stream_disconnected", "stream_connected", "connector_started"):
            break
    return {"before": before, "disconnected_at": start, "evicted_at": None,
            "reason": "connector_restarted", "emitted": None, "checked": True}


def check_run_change(p, outage):
    """Right after a reconnect, before the first read: did the run change while
    we were away? A new emulator process counts events_emitted from 0; a profile
    change is in the control record. Either way no device need show a reset line
    (its new seq may already be past its old one), so every device moves at once.
    At most ~2 s here; the emulator holds 10,000 lines for us meanwhile."""
    if outage.get("checked"):
        return
    st = source_status(timeout=1.0)
    entries = control_record(timeout=1.0) or []
    emitted = st.get("events_emitted")
    if isinstance(emitted, int) and outage.get("emitted") is not None and emitted < outage["emitted"]:
        outage["restarted"] = outage["checked"] = True
        # first_ts = the new emulator's launch profile entry, so a later profile
        # change in this run is still found (profile_changed_since needs it)
        write_run_started(p, TRACKER.switch_all("reconnect_check", latest_profile_ts(entries),
                                                forget=True))
        return
    if entries and profile_changed_since(entries, TRACKER.newest_first_ts):
        outage["checked"] = True        # a connection that drops before its first line
                                        # must not mint the run again
        write_run_started(p, TRACKER.switch_all("reconnect_check", latest_profile_ts(entries)))


def watch_loop(p, stop):
    """The watchdog thread: /status once a second, ledger records on a change.
    Never touches the socket and never polls the producer."""
    while not stop.is_set():
        st = source_status(timeout=0.8) or None
        for event, fields in WATCH.poll(st, time.time()):
            if stop.is_set():           # shutting down: nothing after connector_stopped
                return
            log(f"watchdog: {event}")
            produce_reliably(p, ledger_record(event, WATCH.conn_id, **fields), poll=False)
        _WATCH_WAKE.wait(1.0)


def first_line(p, conn_id, outage, now, connected_at=None):
    """A connection delivered its first line: only now is it a connection
    (ingest-ledger: stream_connected). Returns the gap window, if any."""
    WATCH.connection_open(conn_id)
    CONNECTED.set(1)
    fields = {}
    if outage:
        start = outage["evicted_at"] or outage["disconnected_at"]
        fields = {"down_s": round(now - start, 3), "reason": outage["reason"]}
    ledger(p, "stream_connected", connection_id=conn_id, **fields)
    if not outage or not outage["before"]:
        return None
    return GapWindow(outage["before"], {
        "disconnected_at": iso_ms(outage["disconnected_at"]),
        "evicted_at": iso_ms(outage["evicted_at"]) if outage["evicted_at"] else None,
        "reconnected_at": iso_ms(now),
        "outage_s": fields["down_s"]}, now, restarted=outage.get("restarted", False),
        connected_at=connected_at)


def lose_connection(p, e, conn_id, base, buf, line_no, window, outage):
    """A connection that delivered lines ended: its half line, a gap still
    pending, stream_disconnected, the metric. Returns the new outage."""
    tail = buf[:-1] if buf.endswith(b"\r") else buf
    if tail:
        # a half line is still data the emulator will never resend
        line_no += 1
        LINES.inc()
        handle_line(p, tail, ["cut_at_disconnect"], base, line_no, window)
    if window is not None:
        write_gaps(p, window, conn_id)  # cut short: unseen devices go to not_seen_after
    now = time.time()
    reason = disconnect_reason(e)       # may ask /status; disconnected_at is already taken
    evicted_at = getattr(e, "evicted_at", None)
    fields = {"reason": reason, "detail": str(e), "disconnected_at": iso_ms(now)}
    if evicted_at:
        fields["evicted_at"] = iso_ms(evicted_at)
    ledger(p, "stream_disconnected", connection_id=conn_id, **fields)
    if reason not in ("connector_stopped", "test_disconnect"):
        RECONNECTS.labels(reason=reason).inc()
    return {"before": TRACKER.snapshot(), "disconnected_at": now, "evicted_at": evicted_at,
            "reason": reason, "emitted": WATCH.emitted}


def run(p, restart_check_ts=None, resume=None):
    log(f"instance={INSTANCE} run_id={TRACKER.newest} -> {BOOTSTRAP} topics={RAW_TOPIC},{LEDGER}")
    announce(p, restart_check_ts)
    threading.Thread(target=watch_loop, args=(p, _STOP), daemon=True, name="watchdog").start()

    connections, backoff, outage = 0, BACKOFF_MIN, resume
    while not _STOP.is_set():
        s, conn_id, base, buf, overlong, line_no = None, None, None, b"", False, 0
        first_at, window, wait = None, None, None
        try:
            s = socket.create_connection((EMU_HOST, DATA_PORT), timeout=5)
            s.settimeout(1.0)
            connections += 1
            conn_id = f"c-{INSTANCE[:8]}-{connections:04d}"  # INSTANCE prefix: dlq_id stays
                                            # unique across restarts, since `connections` resets to 0 each process
            base = base_headers(conn_id)
            connected_at = time.time()
            log(f"connected to {EMU_HOST}:{DATA_PORT} as {conn_id}")
            if outage:
                check_run_change(p, outage)
            last = time.time()
            while True:
                if _STOP.is_set():
                    raise Disconnect("connector stopping (SIGTERM)", "connector_stopped")
                if _TEST_DISCONNECT.is_set():
                    raise Disconnect(f"test disconnect for {TEST_DISCONNECT_S:g}s", "test_disconnect")
                try:
                    chunk = s.recv(1 << 16)
                    if not chunk:
                        raise Disconnect("socket closed by server", "source_closed")
                    now = last = time.time()
                    buf += chunk
                    lines, buf, overlong = frame(buf, overlong)
                    if lines:
                        if first_at is None:
                            first_at = now
                            window = first_line(p, conn_id, outage, now, connected_at)
                            outage, backoff = None, BACKOFF_MIN
                        LINES.inc(len(lines))
                    for line, flags in lines:
                        line_no += 1
                        handle_line(p, line, flags, base, line_no, window)
                    if window is not None and now - window.first_line_at >= GAP_WINDOW_S:
                        write_gaps(p, window, conn_id)
                        window = None
                    if STATS["dropped"]:
                        report_drops(p)
                except socket.timeout:
                    now = time.time()
                    if window is not None and now - window.first_line_at >= GAP_WINDOW_S:
                        write_gaps(p, window, conn_id)
                        window = None
                    d = WATCH.evicted(conn_id, now - last, QUIET_S) if first_at else None
                    if d:
                        _, seen_at, clients, when_connected, _ = d
                        ledger(p, "eviction_detected", connection_id=conn_id,
                               connected_clients=clients, clients_when_connected=when_connected,
                               events_emitted=WATCH.emitted)
                        raise Disconnect(f"evicted: connected_clients {when_connected} -> {clients}",
                                         "evicted", evicted_at=seen_at)
                    # Backstop for a watchdog that cannot reach /status: socket open,
                    # no bytes for SILENCE_S. Reconnect rather than wait forever.
                    if silent_too_long(last, now):
                        raise Disconnect(f"no data for {SILENCE_S:g}s - likely evicted", "silent")
        except Exception as e:
            CONNECTED.set(0)
            stopping = _STOP.is_set()
            if not stopping:
                log(f"disconnected: {e}")
            if first_at is not None:    # only a connection that delivered a line is closed
                outage = lose_connection(p, e, conn_id, base, buf, line_no, window, outage)
            if stopping:
                break
            if getattr(e, "reason", None) == "test_disconnect":
                _TEST_DISCONNECT.clear()
                wait = TEST_DISCONNECT_S
            elif first_at is None:      # refused, or closed before a line: back off
                wait, backoff = backoff, min(backoff * 2, BACKOFF_MAX)
            else:
                wait = BACKOFF_MIN
            _STOP.wait(wait)
        finally:
            CONNECTED.set(0)            # also on SIGTERM
            WATCH.connection_closed()
            if s is not None:
                try: s.close()
                except Exception: pass


def _on_signal(signum, frame_):
    _STOP.set()


def _on_test_disconnect(signum, frame_):
    _TEST_DISCONNECT.set()


def main():
    # registered here, not at module level: the unit tests exec this module at
    # collection time and must not have their own handlers replaced
    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)
    if TEST_HOOKS:
        signal.signal(signal.SIGUSR2, _on_test_disconnect)
    serve(REG)                          # first: /metrics answers while Kafka and the emulator come up
    p = producer()
    ledger_records = read_ledger()
    restart_check_ts = restore_run(ledger_records, control_record_when_up())
    resume = resume_from_tail(read_raw_tail(), ledger_records, seed=not restart_check_ts)
    try:
        run(p, restart_check_ts, resume)
    finally:
        _STOP.set()
        _WATCH_WAKE.set()               # the watchdog checks _STOP before each record it writes
        p.flush(5)                      # the contract writes connector_stopped
        ledger(p, "connector_stopped",  # after the producer is flushed
               drops_total=STATS["dropped"], produced=STATS["produced"],
               delivery_errors=STATS["delivery_errors"])
        p.flush(2)                      # 5 + 2 fits Compose's 10s stop grace
        log(f"stopped {STATS}")


if __name__ == "__main__":
    main()

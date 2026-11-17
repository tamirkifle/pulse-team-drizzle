"""
Run assignment for the connector (ING-09). Contract: docs/contracts/raw-events.md#runs

A `POST /profile` (or an emulator restart) sends every device back to seq 1.
The connector finds that in the stream, per device, and mints the run_id:

  * Inside one run, a device's seq and ts rise together. A late event has
    both lower. Only a new run makes seq fall (or repeat) while ts rises.
  * A device that resets while on the newest run starts a new run (mint).
    A device that resets while on an older run joins the newest.
  * After a device resets, a line older than its reset line with a seq at or
    above the reset seq is an old-run straggler: it keeps the previous run.
    One below the reset seq is a new-run event that was held back.

Pure: no Kafka, no I/O. Called once per line on the socket thread, so it uses
byte regexes only and never parses JSON.
"""
import re, secrets, time
from dataclasses import dataclass

DEVICE_RE = re.compile(rb"pulse-dev-[0-9]{3,}")
# The digits must end at a delimiter: a line cut inside its seq ("seq": 4 of
# 412) or a non-integer seq (1e9, 12.5) is unreadable, never a smaller seq.
SEQ_RE = re.compile(rb'"seq":\s*([0-9]+)\s*[,}]')
# The schema's ts pattern: fixed width, so comparing the bytes compares times.
TS_RE = re.compile(rb'"ts":\s*"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z)"')

WARMUP = "warmup"


def scan(line: bytes):
    """(device, seq, ts) from the raw bytes; None for each part not readable."""
    d, s, t = DEVICE_RE.search(line), SEQ_RE.search(line), TS_RE.search(line)
    return (d.group().decode() if d else None,
            int(s.group(1)) if s else None,
            t.group(1) if t else None)


def new_run_id(now=None):
    """r-YYYYMMDD-HHMM-<6 hex>. The random part makes the id identify the run,
    not its start time: two runs in the same minute still differ."""
    now = time.time() if now is None else now
    return time.strftime("r-%Y%m%d-%H%M-", time.gmtime(now)) + secrets.token_hex(3)


@dataclass(frozen=True)
class RunStart:
    """What the connector writes to ingest-ledger as `run_started`."""
    run_id: str
    previous_run_id: str
    first_ts: str | None        # emulator ts of the line that started the run
    first_device: str | None
    cause: str                  # "seq_reset" or "restart_check"


class _Device:
    __slots__ = ("run", "prev_run", "last_seq", "last_ts", "reset_seq", "reset_ts", "unheard")

    def __init__(self, run, seq, ts):
        self.run, self.prev_run = run, None
        self.last_seq, self.last_ts = seq, ts
        self.reset_seq = self.reset_ts = None
        self.unheard = False        # moved by switch_all, no line of its own since


class RunTracker:
    def __init__(self, run_id=WARMUP, first_ts=None, mint=new_run_id):
        self.newest = run_id
        self._newest_first_ts = first_ts.encode() if first_ts else None
        self._mint = mint
        self._devices = {}

    @property
    def newest_first_ts(self):
        return self._newest_first_ts.decode() if self._newest_first_ts else None

    def _start(self, cause, first_ts=None, first_device=None):
        start = RunStart(run_id=self._mint(), previous_run_id=self.newest,
                         first_ts=first_ts.decode() if first_ts else None,
                         first_device=first_device, cause=cause)
        self.newest, self._newest_first_ts = start.run_id, first_ts
        return start

    def force_new_run(self, cause, first_ts=None):
        """Start a run without a reset line (the restart check). first_ts is
        then the emulator ts of the profile change that started it."""
        return self._start(cause, first_ts.encode() if first_ts else None)

    def seed(self, device, run, seq, ts):
        """A device's state from before a connector restart (the raw-events tail,
        ING-03), so its next line is judged against its real last seq."""
        self._devices[device] = _Device(run, seq, ts)

    def snapshot(self):
        """{device: (run, highest in-order seq)}: where each device stood when a
        connection was lost. The gap after the reconnect starts above it."""
        return {d: (st.run, st.last_seq) for d, st in self._devices.items()}

    def switch_all(self, cause, at_ts=None, forget=False):
        """Every device moves to a new run at once: the run changed while we were
        disconnected (ING-03), so no device will show a reset line if its new seq
        already passed its old one.

        at_ts is the run's first_ts: the profile change's emulator ts (or the new
        emulator's launch entry), so a later profile change is still found. It
        also keeps the straggler rule: an older line goes to the previous run.
        forget=True (the emulator restarted, so nothing of the old run can still
        arrive) drops every device instead.

        Each device stays unheard until its next line: one the new run does not
        have (it has fewer devices), or one in a dropout, is moved on to the
        newest run by assign() if a later run has started by then (#94)."""
        start = self._start(cause, at_ts.encode() if at_ts else None)
        if forget or at_ts is None:
            self._devices.clear()
            return start
        t = at_ts.encode()
        for st in self._devices.values():
            if not st.unheard:      # an unheard device was never in st.run
                st.prev_run = st.run
            st.run = self.newest
            st.reset_seq, st.reset_ts = 0, t
            st.last_seq, st.last_ts = 0, t
            st.unheard = True
        return start

    def assign(self, device, seq, ts):
        """The run for one line -> (run_id, RunStart if this line started a run)."""
        if device is None:
            return self.newest, None
        st = self._devices.get(device)
        if st is None:
            if seq is not None and ts is not None:
                self._devices[device] = _Device(self.newest, seq, ts)
            return self.newest, None
        if seq is None or ts is None:
            return st.run, None
        if st.reset_ts is not None and ts < st.reset_ts and seq >= st.reset_seq:
            return st.prev_run, None            # old-run straggler
        if st.unheard:
            # The device's first line since switch_all. If a later run started
            # in the meantime, the device was not heard in the switch run: it
            # joins the newest without a reset line (its seq 1 is above
            # last_seq 0). A line older than the newest run's start is a late
            # line and stays in the switch run.
            st.unheard = False
            first = self._newest_first_ts
            if st.run != self.newest and (first is None or ts >= first):
                st.run = self.newest            # prev_run stays its last real run
                st.reset_seq, st.reset_ts = seq, ts
            st.last_seq, st.last_ts = seq, ts
            return st.run, None
        # <=, not <: a second profile change during the run's first pass sends
        # seq 1 again after seq 1 (a profile change waits for the current pass)
        if seq <= st.last_seq and ts > st.last_ts:
            start = None
            if st.run == self.newest:
                start = self._start("seq_reset", ts, device)
            st.prev_run, st.run = st.run, self.newest
            st.reset_seq, st.reset_ts = seq, ts
            st.last_seq, st.last_ts = seq, ts
            return st.run, start
        # Only a line at or after the newest ts moves the device on. Inside one
        # run seq and ts rise together, so a higher seq with an older ts is an
        # old-run line the straggler rule could not place (after a restart the
        # device has no reset yet): raising last_seq from it would make the
        # device's next line look like a reset.
        if ts >= st.last_ts:
            st.last_ts = ts
            if seq > st.last_seq:
                st.last_seq = seq
        return st.run, None

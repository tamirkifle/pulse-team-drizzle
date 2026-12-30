"""
ING-06: pulsectl dlq replay (ADR-0009, contracts/dlq-events.md#rules). The
selection runs in Postgres, so here it is checked as SQL; tests/smoke/test_dlq_replay.py
runs it against the real table. This file covers the messages and the
lock-send-mark loop with a fake store and producer.
"""
import argparse, base64, pathlib, re, sys
import pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

ctl = load(ROOT / "src" / "ingestion" / "pulsectl.py", "pulsectl_replay_under_test")

CID = "replay-20261107-1922-a7f3c2"


def args(**kw):
    base = dict(run=None, reason=None, since=None, until=None, retry=False, dry_run=False)
    base.update(kw)
    return argparse.Namespace(**base)


def row(n, line=None, flags=None, reason="missing_field", run="r-20261107-1800-aaaaaa"):
    line = line if line is not None else b'{"device_id": "pulse-dev-%03d", "hr_bpm": 1}' % n
    return {"dlq_id": f"emu-1:c-x-0001:{n}", "raw_line_b64": base64.b64encode(line).decode(),
            "source_id": "emu-1", "run_id": run, "ingested_at": "2026-11-07T18:00:%02d.125Z" % n,
            "flags": flags, "reason_code": reason}


class FakeStore:
    """dlq_events rows; lock_batch returns the unmarked ones, as the SQL would."""

    def __init__(self, rows):
        self.rows, self.marked, self.batches = rows, set(), 0

    class _Tx:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def transaction(self):
        return self._Tx()

    def lock_batch(self, where, params, limit):
        self.batches += 1
        skip = set(params.get("skip", ()))
        return [r for r in self.rows if r["dlq_id"] not in self.marked | skip][:limit]

    def mark(self, ids):
        self.marked |= set(ids)

    def counts(self, where, params):
        return [("missing_field", 2)]


class FakeProducer:
    """Acknowledges every message on flush, except those whose dlq_id is in fail."""

    def __init__(self, fail=()):
        self.fail, self.sent, self._pending = set(fail), [], []

    def produce(self, topic, key=None, value=None, headers=None, on_delivery=None):
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": dict(headers)})
        self._pending.append((dict(headers)["replay_of"].decode(), on_delivery))

    def poll(self, timeout=0):
        pass

    def flush(self, timeout=0):
        for dlq_id, cb in self._pending:
            cb("timed out" if dlq_id in self.fail else None, None)
        self._pending = []
        return 0


def run_replay(store, producer, **kw):
    out = []
    code = ctl.replay(store, lambda: producer, args(**kw), CID, out.append)
    return code, out


# ---------------------------------------------------------------- selection

def test_by_default_failed_replays_are_not_selected():
    where, params = ctl.selection(args(run="r-1"), CID)
    assert "d.replayed_at IS NULL" in where
    assert "d.origin <> 'dlq_replay'" in where
    assert "d.run_id = %(run)s" in where and params["run"] == "r-1"


def test_retry_selects_failed_replays_but_never_this_invocations_own():
    where, params = ctl.selection(args(run="r-1", retry=True), CID)
    assert "origin" not in where
    assert "d.connection_id <> %(connection_id)s" in where and params["connection_id"] == CID


def test_a_row_that_already_has_a_failed_replay_is_not_selected():
    """After make db-reset the sink refills replayed_at as NULL."""
    where, _ = ctl.selection(args(reason="malformed_json"), CID)
    assert "NOT EXISTS (SELECT 1 FROM dlq_events c WHERE c.replay_of = d.dlq_id)" in where


def test_time_selects_on_ingested_at():
    where, params = ctl.selection(args(since="2026-11-07T18:00Z", until="2026-11-07T18:05Z"), CID)
    assert "d.ingested_at >= %(since)s::timestamptz" in where
    assert "d.ingested_at < %(until)s::timestamptz" in where
    assert set(params) == {"connection_id", "since", "until"}


def test_the_cli_requires_a_selector():
    with pytest.raises(SystemExit) as e:
        ctl.main(["dlq", "replay"])
    assert e.value.code == 2


def test_the_cli_matches_the_f1_drill(monkeypatch):
    """REL-04's drill calls: pulsectl dlq replay --run <run> --reason missing_field."""
    seen = []
    monkeypatch.setattr(ctl, "dlq_replay", lambda a: seen.append(a) or 0)
    assert ctl.main(["dlq", "replay", "--run", "r-1", "--reason", "missing_field"]) == 0
    assert seen[0].run == "r-1" and seen[0].reason == "missing_field" and not seen[0].retry


def test_the_connection_id_names_one_invocation():
    a, b = ctl.replay_connection_id(0), ctl.replay_connection_id(0)
    assert re.fullmatch(r"replay-19700101-0000-[0-9a-f]{6}", a)
    assert a != b


# ------------------------------------------------------------------ message

def test_the_message_is_the_original_bytes_with_replay_headers():
    line = b'{"device_id": "pulse-dev-1042", "note": "\xff\xfe"}'      # not UTF-8
    key, value, headers = ctl.replay_message(row(7, line, flags="cut_at_disconnect"), CID, 3)
    h = dict(headers)
    assert value == line
    assert key == b"pulse-dev-1042"                 # the connector's byte scan
    assert h["origin"] == b"dlq_replay"
    assert h["replay_of"] == b"emu-1:c-x-0001:7"
    assert h["connection_id"] == CID.encode() and h["line_no"] == b"3"
    # the original line's run, time and flags
    assert h["run_id"] == b"r-20261107-1800-aaaaaa"
    assert h["ingested_at"] == b"2026-11-07T18:00:07.125Z"
    assert h["flags"] == b"cut_at_disconnect"
    assert h["source_id"] == b"emu-1"


def test_a_line_with_no_device_id_keys_on_unknown_and_omits_empty_flags():
    key, _, headers = ctl.replay_message(row(1, b"NOT-JSON{{{"), CID, 1)
    assert key == b"unknown"
    assert "flags" not in dict(headers)


# --------------------------------------------------------------------- loop

def test_every_row_is_sent_once_and_marked():
    store, p = FakeStore([row(n) for n in range(1, 6)]), FakeProducer()
    code, out = run_replay(store, p, run="r-1")
    assert code == 0
    assert store.marked == {r["dlq_id"] for r in store.rows}
    assert [m["headers"]["line_no"] for m in p.sent] == [b"1", b"2", b"3", b"4", b"5"]
    assert all(m["topic"] == "raw-events" for m in p.sent)
    assert out[0] == f"{CID}: replayed 5 rows to raw-events"


def test_a_second_replay_sends_nothing():
    store = FakeStore([row(n) for n in range(1, 4)])
    run_replay(store, FakeProducer(), run="r-1")
    p2 = FakeProducer()
    code, out = run_replay(store, p2, run="r-1")
    assert code == 0 and p2.sent == []
    assert out[0] == f"{CID}: replayed 0 rows to raw-events"


def test_line_numbers_continue_across_batches(monkeypatch):
    monkeypatch.setattr(ctl, "REPLAY_BATCH", 2)
    store, p = FakeStore([row(n) for n in range(1, 6)]), FakeProducer()
    assert run_replay(store, p, run="r-1")[0] == 0
    assert [int(m["headers"]["line_no"]) for m in p.sent] == [1, 2, 3, 4, 5]
    assert store.batches == 4                       # 2 + 2 + 1, then an empty one


def test_a_failed_delivery_stays_unmarked_and_stops_the_run(monkeypatch):
    """Without the stop, the next batch would select the failed row again, forever."""
    monkeypatch.setattr(ctl, "REPLAY_BATCH", 2)
    rows = [row(n) for n in range(1, 6)]
    store, p = FakeStore(rows), FakeProducer(fail={rows[1]["dlq_id"]})
    code, out = run_replay(store, p, run="r-1")
    assert code == 1
    assert store.marked == {rows[0]["dlq_id"]}     # its batch-mate is still marked
    assert len(p.sent) == 2 and store.batches == 1
    assert "1 rows not delivered" in out[-1]


def test_no_acknowledgement_in_time_counts_as_failed():
    class Silent(FakeProducer):
        def flush(self, timeout=0):
            return len(self._pending)               # nothing acknowledged
    store = FakeStore([row(1)])
    code, _ = run_replay(store, Silent(), run="r-1")
    assert code == 1 and store.marked == set()


def test_a_row_whose_bytes_cannot_be_decoded_is_skipped_not_marked(monkeypatch):
    """It sorts first on every run; without the skip each run would stop after one batch."""
    monkeypatch.setattr(ctl, "REPLAY_BATCH", 2)
    bad = dict(row(1), raw_line_b64="***")
    rows = [bad] + [row(n) for n in range(2, 6)]
    store, p = FakeStore(rows), FakeProducer()
    code, out = run_replay(store, p, run="r-1")
    assert code == 1
    assert store.marked == {r["dlq_id"] for r in rows[1:]}     # the rest all went
    assert "1 rows could not be decoded" in out[-1]


def test_a_produce_error_counts_as_failed():
    from confluent_kafka import KafkaException
    class Fatal(FakeProducer):
        def produce(self, *a, **kw):
            raise KafkaException("fatal idempotence error")
    store = FakeStore([row(1)])
    code, _ = run_replay(store, Fatal(), run="r-1")
    assert code == 1 and store.marked == set()


# ---------------------------------------------------------------- exit codes

def test_postgres_unreachable_exits_2(monkeypatch):
    import psycopg
    def down():
        raise psycopg.OperationalError("connection refused")
    monkeypatch.setattr(ctl.Store, "connect", staticmethod(down))
    assert ctl.main(["dlq", "replay", "--run", "r-1"]) == 2


class _Conn:
    def close(self):
        pass


def test_kafka_unreachable_exits_2(monkeypatch):
    monkeypatch.setattr(ctl.Store, "connect", staticmethod(lambda: ctl.Store(_Conn())))
    def down():
        raise ctl.Unreachable("cannot reach Kafka")
    monkeypatch.setattr(ctl, "replay_producer", down)
    assert ctl.main(["dlq", "replay", "--run", "r-1"]) == 2


def test_a_selection_postgres_refuses_exits_2(monkeypatch):
    import psycopg
    def refuse(self, where, params):
        raise psycopg.DataError('invalid input syntax for type timestamp with time zone: "banana"')
    monkeypatch.setattr(ctl.Store, "connect", staticmethod(lambda: ctl.Store(_Conn())))
    monkeypatch.setattr(ctl.Store, "counts", refuse)
    assert ctl.main(["dlq", "replay", "--since", "banana", "--dry-run"]) == 2


def test_a_dry_run_sends_and_marks_nothing():
    store = FakeStore([row(1)])
    made = []
    out = []
    code = ctl.replay(store, lambda: made.append(1), args(run="r-1", dry_run=True), CID, out.append)
    assert code == 0 and made == [] and store.marked == set() and store.batches == 0
    assert out[0] == "dry run: 2 rows would be replayed"

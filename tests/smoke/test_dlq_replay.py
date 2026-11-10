"""
ING-06: pulsectl dlq replay (ADR-0009, contracts/dlq-events.md#replay).

- The selection against the real dlq_events table: rows already replayed, failed
  replays, rows with a failed replay, and a row another replay holds locked.
- T2.8: F1 (50 corrupt `mixed` plus a 15 s schema change), the rename added to
  the alias map, a replay of the run. Every renamed row is stored with
  origin = dlq_replay (O8 by its definition in ADR-0002; reconciliation is not
  built yet), every other row fails again as a new DLQ row linked by replay_of,
  and a second replay sends nothing.

Needs the full stack with the Flink job (`make up`). Takes about 2 min. T2.8 writes
the rename into src/ingestion/validator/aliases.json and restores it afterwards.
"""
import base64, json, os, pathlib, subprocess, sys, time, uuid
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, port_open, ROOT

h = load(ROOT / "tests" / "smoke" / "test_ingest_sink.py", "ingest_sink_smoke_helpers")
control, ends, read, query, wait_for_rows, PG = (h.control, h.ends, h.read, h.query,
                                                  h.wait_for_rows, h.PG)
os.environ.setdefault("PGPORT", str(PG["port"]))      # pulsectl reads libpq's variables
os.environ.setdefault("KAFKA_BOOTSTRAP", h.KAFKA)
ctl = load(ROOT / "src" / "ingestion" / "pulsectl.py", "pulsectl_replay_smoke")

ALIASES = ROOT / "src" / "ingestion" / "validator" / "aliases.json"
RENAMES = {"version": 1, "aliases": {"hr_bpm": "heart_rate_bpm", "spo2": "spo2_pct"}}

pytestmark = [
    pytest.mark.smoke,
    pytest.mark.skipif(not (port_open("localhost", h.CONTROL_PORT) and port_open("localhost", PG["port"])),
                       reason="stack is not running - `make up` first"),
]


def replay(**kw):
    """Run pulsectl dlq replay in-process. (exit code, sent count, output lines)."""
    import argparse
    a = dict(run=None, reason=None, since=None, until=None, retry=False, dry_run=False)
    a.update(kw)
    out, store = [], ctl.Store.connect()
    try:
        code = ctl.replay(store, ctl.replay_producer, argparse.Namespace(**a),
                          ctl.replay_connection_id(), out.append)
    finally:
        store.close()
    sent = int(out[0].split("replayed ")[1].split(" ")[0])
    return code, sent, out


def validator_sees(text):
    """The bind mount reaches the container after a delay (44 ms measured idle on
    Docker Desktop, longer under load). A line replayed before that is validated
    with the old map and fails again."""
    r = subprocess.run(["docker", "compose", "exec", "-T", "validator", "cat",
                        "/app/validator-conf/aliases.json"], capture_output=True, text=True, cwd=ROOT)
    return r.returncode == 0 and r.stdout == text


def wait_for(what, check, timeout_s):
    deadline = time.time() + timeout_s
    while True:
        result = check()
        if result or time.time() > deadline:
            return result
        time.sleep(2)


# ---------------------------------------------------------------- selection

def test_the_selection_on_the_real_table():
    """Rows inserted straight into dlq_events under source_id `smoke-test`. Their
    bytes are garbage, so each replay fails again and comes back as a DLQ row of
    the same run: that checks the chain too. Rows are deleted at the end; the
    failure records stay in dlq-events for the topic's 7 days."""
    import psycopg
    tag = f"smoke-replay-{uuid.uuid4().hex[:8]}"

    def row(name, origin="live", replay_of=None, replayed=False):
        raw = f"NOT-JSON {tag} {name} pulse-dev-001".encode()
        return {"dlq_id": f"smoke-test:{tag}:{name}", "source_id": "smoke-test", "run_id": tag,
                "device_id": "pulse-dev-001", "seq": None, "reason_code": "malformed_json",
                "rule": "json", "detail": json.dumps([{"reason_code": "malformed_json"}]),
                "raw_line": raw.decode(), "raw_line_b64": base64.b64encode(raw).decode(),
                "origin": origin, "replay_of": replay_of, "flags": None, "contract_version": "smoke",
                "connection_id": tag, "line_no": 1, "ingested_at": "2026-11-07T00:00:00.000Z",
                "validated_at": "2026-11-07T00:00:00.001Z",
                "replayed_at": "2026-11-07T00:01:00Z" if replayed else None}

    fresh, locked = row("fresh"), row("locked")
    done = row("done", replayed=True)
    failed_replay = row("failed", origin="dlq_replay", replay_of="smoke-test:elsewhere:1")
    parent = row("parent")
    child = row("child", origin="dlq_replay", replay_of=parent["dlq_id"])
    rows = [fresh, locked, done, failed_replay, parent, child]
    cols = list(fresh)
    with psycopg.connect(**PG, autocommit=True) as conn:
        for r in rows:
            conn.execute(f"INSERT INTO dlq_events ({', '.join(cols)}) VALUES "
                         f"({', '.join(['%s'] * len(cols))})", [r[c] for c in cols])
        try:
            # another replay holds `locked`: this one skips it
            with psycopg.connect(**PG) as other:
                other.execute("SELECT 1 FROM dlq_events WHERE dlq_id = %s FOR UPDATE",
                              (locked["dlq_id"],))
                code, sent, out = replay(run=tag)
                assert code == 0 and sent == 1, out           # fresh only
                other.rollback()

            def replayed():
                return {d for d, t in conn.execute(
                    "SELECT dlq_id, replayed_at FROM dlq_events WHERE run_id = %s", (tag,)) if t}
            assert replayed() == {fresh["dlq_id"], done["dlq_id"]}

            code, sent, out = replay(run=tag)                 # the lock is gone
            assert code == 0 and sent == 1, out
            assert replayed() == {fresh["dlq_id"], done["dlq_id"], locked["dlq_id"]}

            # each replay failed again: a new row whose replay_of is the row replayed
            def children():
                return {p for (p,) in conn.execute(
                    "SELECT replay_of FROM dlq_events WHERE run_id = %s AND origin = 'dlq_replay' "
                    "AND connection_id LIKE 'replay-%%'", (tag,))}
            assert wait_for("the failed replays", lambda: {fresh["dlq_id"], locked["dlq_id"]} <= children(), 60), \
                f"failed replays not linked by replay_of: {children()}"

            code, sent, out = replay(run=tag)
            assert code == 0 and sent == 0, out               # a second replay sends nothing

            # --retry: the failed replays (old and new), never the parent or done rows
            retried = {failed_replay["dlq_id"], child["dlq_id"]} | {
                d for (d,) in conn.execute("SELECT dlq_id FROM dlq_events WHERE run_id = %s "
                                           "AND connection_id LIKE 'replay-%%'", (tag,))}
            code, sent, out = replay(run=tag, retry=True)
            assert code == 0 and sent == 4 == len(retried), out   # failed, child, 2 new failures
            # their failures land before the rows are deleted, so none arrives after
            assert wait_for("the --retry failures", lambda: retried <= children(), 60)
        finally:
            conn.execute("DELETE FROM dlq_events WHERE run_id = %s", (tag,))


# --------------------------------------------------------------------- T2.8

def test_t2_8_f1_replay():
    original = ALIASES.read_bytes()
    try:
        control("/reset")
        start = ends("dlq-events")
        control("/inject", {"scenario": "corrupt", "params": {"count": 50, "mode": "mixed"}})
        control("/inject", {"scenario": "schema-change"})
        time.sleep(20)                    # the 15 s rename

        # A large corrupt inject is spread over time: wait until all 50 are in and quiet.
        def settled(state={"n": -1}):
            recs = [r for r in map(json.loads, read("dlq-events", start)) if r["source_id"] == "emu-1"]
            corrupt = [r for r in recs if r["reason_code"] != "missing_field"]
            quiet, state["n"] = len(recs) == state["n"], len(recs)
            return recs if quiet and len(corrupt) >= 50 else None
        recs = wait_for("50 corrupt lines in dlq-events", settled, 120)
        control("/reset")
        assert recs, "fewer than 50 corrupt lines reached dlq-events in 2 min"
        runs = {r["run_id"] for r in recs}
        assert len(runs) == 1, f"F1 spans several runs: {runs}"
        run = runs.pop()
        renamed = [r for r in recs if r["reason_code"] == "missing_field"]
        corrupt = [r for r in recs if r["reason_code"] != "missing_field"]
        assert renamed, "the schema change produced no renamed rows"
        ids = [r["dlq_id"] for r in recs]
        assert not wait_for_rows("SELECT dlq_id FROM dlq_events", ids), "the sink has not written every row"

        ALIASES.write_text(json.dumps(RENAMES) + "\n")     # "update validation" (ADR-0009)
        assert wait_for("the validator to see the alias map",
                        lambda: validator_sees(json.dumps(RENAMES) + "\n"), 30)
        since = min(r["ingested_at"] for r in recs)
        code, sent, out = replay(run=run, since=since)
        print("\n" + "\n".join(out))
        assert code == 0 and sent >= len(recs), out

        # O8: every renamed row is stored, with origin = dlq_replay
        want = {(r["device_id"], r["seq"]) for r in renamed}
        def stored():
            got = set(query("SELECT device_id, seq FROM telemetry WHERE run_id = %s AND origin = 'dlq_replay'",
                            (run,)))
            return want <= got
        assert wait_for("the replayed rows in telemetry", stored, 180), \
            f"renamed rows not stored as dlq_replay within 180 s"

        # O3 stays: every other row failed again, as a new row linked by replay_of
        want_links = {r["dlq_id"] for r in corrupt}
        def linked():
            got = {p for (p,) in query("SELECT replay_of FROM dlq_events WHERE run_id = %s "
                                       "AND replay_of IS NOT NULL", (run,))}
            return want_links <= got
        assert wait_for("the failed replays in dlq_events", linked, 60), "a corrupt line has no failed replay"
        assert not set(query("SELECT replay_of FROM dlq_events WHERE replay_of = ANY(%s)",
                             ([r["dlq_id"] for r in renamed],))), "a renamed line failed again"

        code, sent, out = replay(run=run, since=since)
        assert code == 0 and sent == 0, out                  # a second replay re-sends nothing
        print(f"T2.8: {len(renamed)} renamed rows stored as dlq_replay, "
              f"{len(corrupt)} corrupt rows failed again, second replay sent 0")
    finally:
        ALIASES.write_bytes(original)

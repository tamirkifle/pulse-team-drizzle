"""
pulsectl run start (ING-09): POST /profile, then wait for the connector's
run_started in ingest-ledger and print the run_id.
"""
import pathlib, sys
import pytest
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import load, ROOT

ctl = load(ROOT / "src" / "ingestion" / "pulsectl.py", "pulsectl_under_test")


def test_wait_finds_the_first_run_started_for_this_source():
    records = [{"event": "stream_connected", "source_id": "emu-1", "run_id": "warmup"},
               {"event": "run_started", "source_id": "emu-2", "run_id": "r-other"},
               {"event": "run_started", "source_id": "emu-1", "run_id": "r-new", "cause": "seq_reset"},
               {"event": "run_started", "source_id": "emu-1", "run_id": "r-later", "cause": "seq_reset"}]
    assert ctl.wait_for_run_started(records, "emu-1")["run_id"] == "r-new"


def test_wait_returns_none_without_it():
    records = [{"event": "connector_started", "source_id": "emu-1", "run_id": "warmup"}]
    assert ctl.wait_for_run_started(records, "emu-1") is None


def test_cli_requires_a_profile():
    with pytest.raises(SystemExit) as e:
        ctl.main(["run", "start"])
    assert e.value.code == 2


def test_run_start_prints_the_run_id(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(ctl, "ledger_end", lambda: 7)
    monkeypatch.setattr(ctl, "post_profile", lambda name: calls.append(name))
    monkeypatch.setattr(ctl, "ledger_from", lambda offset, timeout_s: (
        calls.append(offset) or iter([{"event": "run_started", "source_id": "emu-1", "cause": "seq_reset",
                                       "run_id": "r-20261101-1711-a7f3c2"}])))
    assert ctl.main(["run", "start", "--profile", "soak-200"]) == 0
    assert calls == ["soak-200", 7]           # offset noted before the profile call
    assert capsys.readouterr().out.strip() == "r-20261101-1711-a7f3c2"


def test_run_start_times_out_with_exit_1(monkeypatch, capsys):
    monkeypatch.setattr(ctl, "ledger_end", lambda: 0)
    monkeypatch.setattr(ctl, "post_profile", lambda name: None)
    monkeypatch.setattr(ctl, "ledger_from", lambda offset, timeout_s: iter([]))
    assert ctl.main(["run", "start", "--profile", "soak-200", "--timeout", "1"]) == 1
    assert "is the connector running?" in capsys.readouterr().err


def test_run_start_profile_failure_exits_2(monkeypatch, capsys):
    def boom(name):
        raise OSError("connection refused")
    monkeypatch.setattr(ctl, "ledger_end", lambda: 0)
    monkeypatch.setattr(ctl, "post_profile", boom)
    assert ctl.main(["run", "start", "--profile", "soak-200"]) == 2
    assert "POST /profile failed" in capsys.readouterr().err


def test_wait_skips_a_restart_check_run():
    # a connector restart in the same window is not the run this POST started
    records = [{"event": "run_started", "source_id": "emu-1", "run_id": "r-restart", "cause": "restart_check"},
               {"event": "run_started", "source_id": "emu-1", "run_id": "r-new", "cause": "seq_reset"}]
    assert ctl.wait_for_run_started(records, "emu-1")["run_id"] == "r-new"


def test_kafka_unreachable_before_the_call_exits_2(monkeypatch, capsys):
    def boom():
        raise RuntimeError("KafkaException: broker transport failure")
    called = []
    monkeypatch.setattr(ctl, "ledger_end", boom)
    monkeypatch.setattr(ctl, "post_profile", lambda name: called.append(name))
    assert ctl.main(["run", "start", "--profile", "soak-200"]) == 2
    assert called == []                         # the profile is not changed
    assert "ingest-ledger" in capsys.readouterr().err


def test_kafka_lost_after_the_call_exits_2(monkeypatch, capsys):
    def broken(offset, timeout_s):
        raise RuntimeError("KafkaException: broker transport failure")
        yield
    monkeypatch.setattr(ctl, "ledger_end", lambda: 0)
    monkeypatch.setattr(ctl, "post_profile", lambda name: None)
    monkeypatch.setattr(ctl, "ledger_from", broken)
    assert ctl.main(["run", "start", "--profile", "soak-200"]) == 2
    assert "profile was applied" in capsys.readouterr().err

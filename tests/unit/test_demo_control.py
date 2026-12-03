"""REL-08: the demo's control endpoint and dashboard (src/reliability-devops/demo/).

No stack needed: Docker, the emulator, Grafana and Postgres are replaced where a test
touches them. The F1/F2 steps themselves are drill.py's, tested in test_drill.py and
run end to end by `make f1` / `make f2`.
"""
import http.client
import http.server
import json
import pathlib
import re
import sys
import threading

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from conftest import ROOT, load

DEMO = ROOT / "src" / "reliability-devops" / "demo"
control = load(DEMO / "control.py", "demo_control")
build = load(DEMO / "grafana" / "build_dashboard.py", "demo_build_dashboard")


# ------------------------------------------------------------------ plumbing
def frame(kind, data):
    return bytes([kind, 0, 0, 0]) + len(data).to_bytes(4, "big") + data


def test_demux_keeps_stdout_bytes_exactly():
    """Without a TTY the file's own bytes come back: no \\r\\n (the bug a TTY exec had)."""
    raw = frame(1, b'{"version": 0,') + frame(2, b"warning\n") + frame(1, b' "aliases": {}}\n')
    assert control.demux(raw) == b'{"version": 0, "aliases": {}}\n'


def test_demux_ignores_a_truncated_frame():
    assert control.demux(frame(1, b"ok") + b"\x01\x00\x00") == b"ok"


def test_only_grafana_origins_are_allowed():
    assert control.origin_allowed(None)                       # curl on the host
    assert control.origin_allowed("http://localhost:3000")
    assert control.origin_allowed("http://127.0.0.1:3000/")
    assert not control.origin_allowed("http://evil.example")
    assert not control.origin_allowed("http://localhost:3000.evil.example")


def test_without_renames_undoes_with_renames_and_raises_the_version():
    start = {"version": 4, "aliases": {"temp": "skin_temp_c"}}
    added = control.drill.with_renames(start)
    undone = control.without_renames(added)
    assert undone["aliases"] == start["aliases"]
    assert undone["version"] == 6                             # every change raises it


def test_without_renames_keeps_an_operator_alias_with_the_same_key():
    """Only the F1 pair is taken out, not a different mapping someone added."""
    m = {"version": 1, "aliases": {"hr_bpm": "something_else"}}
    assert control.without_renames(m)["aliases"] == {"hr_bpm": "something_else"}


def test_leaked_renames(tmp_path, monkeypatch):
    aliases = tmp_path / "aliases.json"
    monkeypatch.setattr(control.drill, "ALIASES", aliases)
    aliases.write_text('{"version": 0, "aliases": {}}\n')
    assert control.leaked_renames() == []
    aliases.write_text(json.dumps(control.drill.with_renames({"version": 0, "aliases": {}})))
    assert control.leaked_renames() == sorted(control.drill.F1_ALIASES)


# ------------------------------------------------------------------ state
@pytest.fixture
def demo(monkeypatch):
    monkeypatch.setattr(control, "annotate", lambda *a, **k: None)
    return control.Demo()


def test_one_failure_at_a_time(demo):
    demo.failure = "f2"
    with pytest.raises(control.Refused, match="recover F2 first"):
        demo._claim("F1")
    with pytest.raises(control.Refused, match="recover F2 first"):
        demo.f1_recover()


def test_a_running_step_blocks_the_others(demo):
    demo._claim("New run")
    with pytest.raises(control.Refused, match="New run is still running"):
        demo._claim("F2")
    demo._release()
    demo._claim("F2")                                         # free again


def test_recover_f2_needs_flink_down(demo, monkeypatch):
    monkeypatch.setattr(control, "running", lambda c: True)
    with pytest.raises(control.Refused, match="Flink is running"):
        demo.f2_recover()
    assert demo.busy is None


def test_recover_f2_waits_for_detection(demo, monkeypatch):
    """Pressed right after the kill, the job still reads RUNNING and the view is fresh,
    so a "recovered" then would be false (seen live: "fresh 0.0 s after the restart")."""
    monkeypatch.setattr(control, "running", lambda c: False)
    monkeypatch.setattr(control, "freshness", lambda: 1.2)
    demo.failure, demo.f2 = "f2", {"stale": False}
    with pytest.raises(control.Refused, match="not detected yet"):
        demo.f2_recover()
    assert demo.busy is None


def test_recover_f2_after_detection(demo, monkeypatch):
    monkeypatch.setattr(control, "running", lambda c: False)
    started = []
    monkeypatch.setattr(control, "start_taskmanager", lambda: started.append(1))
    monkeypatch.setattr(demo, "_background", lambda fn, *args: None)
    demo.failure, demo.f2 = "f2", {"stale": True, "run_id": "r-1", "t0": 0, "before": {}}
    demo.f2_recover()
    assert started == [1] and demo.failure is None


def test_recover_f1_with_nothing_to_replay(demo, monkeypatch):
    monkeypatch.setattr(control, "current_run", lambda: "r-1")
    monkeypatch.setattr(control, "scalar", lambda sql, params=None: 0)
    with pytest.raises(control.Refused, match="inject F1 first"):
        demo.f1_recover()
    assert demo.busy is None and demo.failure is None


def test_recover_f1_after_a_restart_replays_what_waits(demo, monkeypatch):
    """The service forgot the F1, but the run still has renamed rows in the DLQ."""
    monkeypatch.setattr(control, "current_run", lambda: "r-1")
    monkeypatch.setattr(control, "scalar", lambda sql, params=None: 12)
    started = []
    monkeypatch.setattr(demo, "_background", lambda fn, *args: started.append(args))
    demo.f1_recover()
    assert demo.failure == "f1" and demo.busy == "Recover F1"
    assert started[0][0]["run_id"] == "r-1" and started[0][0]["head"] is None


# ------------------------------------------------------------------ HTTP
@pytest.fixture
def server(monkeypatch):
    calls = []
    monkeypatch.setattr(control, "annotate", lambda *a, **k: None)

    def ok():
        calls.append("ok")
        return "done"

    def refused():
        raise control.Refused("press Reset first")

    monkeypatch.setattr(control, "ACTIONS", {"/ok": ok, "/refused": refused})
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), control.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield srv.server_address[1], calls
    srv.shutdown()


def request(port, method, path, headers=None):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    c.request(method, path, body=b"{}" if method == "POST" else None, headers=headers or {})
    r = c.getresponse()
    body = r.read()
    return r.status, dict(r.getheaders()), json.loads(body) if body else None


GRAFANA = {"Origin": "http://localhost:3000", "X-Grafana-Action": "1",
           "Content-Type": "application/json"}


def test_post_from_grafana_runs_the_action(server):
    port, calls = server
    status, headers, body = request(port, "POST", "/ok", GRAFANA)
    assert (status, body["message"], calls) == (200, "done", ["ok"])
    assert headers["Access-Control-Allow-Origin"] == "http://localhost:3000"


def test_post_without_the_action_header_is_refused(server):
    port, calls = server
    status, _, _ = request(port, "POST", "/ok", {"Content-Type": "application/json"})
    assert status == 403 and calls == []


def test_post_from_another_origin_is_refused(server):
    port, calls = server
    status, headers, _ = request(port, "POST", "/ok", {**GRAFANA, "Origin": "http://evil.example"})
    assert status == 403 and calls == []
    assert "Access-Control-Allow-Origin" not in headers


def test_preflight(server):
    port, _ = server
    ask = {"Origin": "http://localhost:3000", "Access-Control-Request-Method": "POST",
           "Access-Control-Request-Headers": "content-type,x-grafana-action"}
    status, headers, _ = request(port, "OPTIONS", "/ok", ask)
    assert status == 204
    assert headers["Access-Control-Allow-Headers"] == "content-type,x-grafana-action"
    status, _, _ = request(port, "OPTIONS", "/ok", {**ask, "Origin": "http://evil.example"})
    assert status == 403


def test_unknown_action_is_404_and_refusal_is_409(server):
    port, calls = server
    assert request(port, "POST", "/kill-anything", GRAFANA)[0] == 404
    status, _, body = request(port, "POST", "/refused", GRAFANA)
    assert (status, body["message"]) == (409, "press Reset first")
    assert calls == []


# ------------------------------------------------------------------ dashboard
def test_dashboard_json_is_current():
    """dashboards/pipeline-demo.json is what build_dashboard.py writes: edit the script."""
    assert build.OUT.read_text() == build.render()


def test_every_image_on_the_canvas_is_a_current_file():
    """A missing image shows nothing and logs nothing, so check every one Grafana is asked for."""
    used = set(build.images(build.dashboard()))
    assert used and all((build.ICONS / name).is_file() for name in used), used
    for name, draw in build.GENERATED.items():
        assert (build.ICONS / name).read_text() == draw(), name
    assert not any(e["type"] == "icon" for e in build.canvas_elements())   # they blink


def test_every_button_is_an_allowlisted_action():
    paths = {b[0] for b in build.BUTTONS}
    assert paths == {"/f1", "/f1/recover", "/f2", "/f2/recover", "/new-run", "/reset"}
    src = (DEMO / "control.py").read_text()
    for p in paths:
        assert f'"{p}": DEMO.' in src


def test_every_field_on_the_canvas_comes_from_a_query():
    """A typo in a field name leaves a box grey with no error, so check them all."""
    produced = set()
    for t in build.CANVAS_TARGETS:
        if "legendFormat" in t:
            produced.add(t["legendFormat"])
        else:
            produced |= set(re.findall(r"\bAS (\w+)", t["rawSql"]))
    used = set(_fields(build.canvas_elements()))       # elements and their connections
    assert used and used <= produced, used - produced
    assert {name for name, *_ in build.FIELDS} | set(build.MAPPINGS) <= produced


def _fields(obj):
    if isinstance(obj, dict):
        if isinstance(obj.get("field"), str) and obj["field"]:
            yield obj["field"]
        for v in obj.values():
            yield from _fields(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _fields(v)


def test_element_names_are_unique_and_every_arrow_has_a_target():
    """Arrows find their target by name, so a duplicate or a renamed box breaks one silently."""
    els = build.canvas_elements()
    names = [e["name"] for e in els]
    assert len(names) == len(set(names))
    assert all(c["targetName"] in names for e in els for c in e["connections"])

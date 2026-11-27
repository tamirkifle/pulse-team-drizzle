#!/usr/bin/env python3
"""REL-08: writes dashboards/pipeline-demo.json, the Pulse Demo dashboard.

    python3 src/reliability-devops/demo/grafana/build_dashboard.py          # write it
    python3 src/reliability-devops/demo/grafana/build_dashboard.py --check  # CI: is it current?

The Canvas pipeline view has about 60 elements, and every one has a position. Writing
the JSON by hand makes a moved box a dozen edits, so edit this file and run it. The
JSON is committed, because Grafana provisions it as it is.

Every colour on the diagram comes from data: a stage's border, top bar and value take
the thresholds of the field that measures it (FIELDS below), and an arrow takes the
thresholds and the width of its rate. The queries are the trust view's where one
exists (dashboards contract), so the two views cannot disagree.
"""
import argparse
import json
import pathlib
import sys

OUT = pathlib.Path(__file__).resolve().parent / "dashboards" / "pipeline-demo.json"
PROM = {"type": "prometheus", "uid": "prometheus"}
PG = {"type": "grafana-postgresql-datasource", "uid": "timescaledb"}
MIXED = {"type": "datasource", "uid": "-- Mixed --"}
FLINK_GROUP = "prc-02-thin-slice"              # pulse_stack.FLINK_JOB

# The palette. Bright colours carry state; the boxes stay dark so state is what you see.
GREEN, AMBER, RED, GREY = "#22c55e", "#f59e0b", "#ef4444", "#64748b"
BLUE = "#38bdf8"
BOX_BG, TOPIC_BG, TEXT, MUTED = "#0f172a", "#111c33", "#f8fafc", "#94a3b8"

# The canvas is drawn on a W x H grid and placed in percent, so it scales with the panel.
W, H = 1340, 400


# ------------------------------------------------------------------ queries
def prom(ref, expr, name):
    return {"refId": ref, "datasource": PROM, "expr": expr, "legendFormat": name,
            "instant": True, "range": False, "format": "time_series"}


def sql(ref, query):
    return {"refId": ref, "datasource": PG, "format": "table", "rawQuery": True,
            "editorMode": "code", "rawSql": query}


RATE = "sum(rate({m}[15s])) or on() vector(0)"
CURRENT_RUN = ("(SELECT run_id FROM ingest_ledger WHERE event = 'run_started' "
               "ORDER BY logged_at DESC LIMIT 1)")
# The trust view's lag panel (30 s floor) over the ingest rate: seconds of events behind.
BEHIND = ("(sum(min_over_time((kafka_consumergroup_lag{{consumergroup=\"{g}\"}} >= 0)[30s:5s])) "
          "or on() vector(0)) / clamp_min(sum(rate(pulse_connector_lines_total[1m])), 1)")

CANVAS_TARGETS = [
    prom("A", RATE.format(m="pulse_connector_lines_total"), "src_rate"),
    prom("B", "max(pulse_connector_connected) or on() vector(0)", "connected"),
    prom("C", BEHIND.format(g="pulse-validator"), "raw_behind"),
    prom("D", RATE.format(m="pulse_validator_events_total"), "validated_rate"),
    prom("E", RATE.format(m='pulse_validator_events_total{result="valid"}'), "valid_rate"),
    prom("F", RATE.format(m='pulse_validator_events_total{result="dlq"}'), "dlq_rate"),
    prom("G", RATE.format(m='pulse_validator_events_total{result="dlq"}'), "dlq_arrow"),
    prom("H", BEHIND.format(g=FLINK_GROUP), "flink_behind"),
    # 2 running, 1 TaskManager up but the job not running yet, 0 TaskManager down
    prom("I", '(min(up{job="flink"}) or on() vector(0)) * '
              '(1 + ((max(flink_jobmanager_job_uptime) > bool 0) or on() vector(0)))', "flink_state"),
    prom("J", 'sum(flink_taskmanager_job_task_operator_numRecordsOutPerSecond'
              '{operator_name="Source:_valid_events"}) or on() vector(0)', "flink_in_rate"),
    prom("K", 'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond'
              '{operator_name="Sink:_telemetry"}) or on() vector(0)', "stored_rate"),
    sql("L", "SELECT round(extract(epoch FROM now() - max(ts))::numeric, 1) AS freshness, "
             f"count(*) FILTER (WHERE run_id = {CURRENT_RUN}) AS run_devices "
             "FROM device_state"),
    sql("M", f"SELECT count(*) FILTER (WHERE replay_of IS NULL) AS dlq_run, "
             f"count(*) FILTER (WHERE replayed_at IS NOT NULL) AS replayed_run, "
             f"{CURRENT_RUN} AS run_id "
             f"FROM dlq_events WHERE run_id = {CURRENT_RUN}"),
]
# The arrows' own copies of the rates, in a short unit ("167/s") that fits between boxes
# on a 1280-px projector; a field has one unit, so the boxes keep theirs ("167 ev/s").
ARROW_RATES = {"a_src": "src_rate", "a_validated": "validated_rate", "a_valid": "valid_rate",
               "a_flink_in": "flink_in_rate", "a_stored": "stored_rate"}
_expr = {t["legendFormat"]: t["expr"] for t in CANVAS_TARGETS if "legendFormat" in t}
CANVAS_TARGETS += [prom(f"R{i}", _expr[box], arrow) for i, (arrow, box) in enumerate(ARROW_RATES.items())]


# ------------------------------------------------------------------ field config
def steps(*pairs):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in pairs]}


def override(name, **props):
    return {"matcher": {"id": "byName", "options": name},
            "properties": [{"id": k, "value": v} for k, v in props.items()]}


RATE_UNIT = "suffix: ev/s"
ARROW_UNIT = "suffix:/s"
SECONDS = "suffix: s"          # 0.2 s, not 200 ms: one unit across the diagram
FIELDS = [
    # name, unit, decimals, thresholds, extra
    *[(a, ARROW_UNIT, 0, steps((None, RED), (0.5, GREEN)), {"min": 0, "max": 250}) for a in ARROW_RATES],
    ("src_rate", RATE_UNIT, 0, steps((None, RED), (0.5, GREEN)), {"min": 0, "max": 250}),
    ("validated_rate", RATE_UNIT, 0, steps((None, RED), (0.5, GREEN)), {"min": 0, "max": 250}),
    ("valid_rate", RATE_UNIT, 0, steps((None, RED), (0.5, GREEN)), {"min": 0, "max": 250}),
    ("flink_in_rate", RATE_UNIT, 0, steps((None, RED), (0.5, GREEN)), {"min": 0, "max": 250}),
    ("stored_rate", RATE_UNIT, 0, steps((None, RED), (0.5, GREEN)), {"min": 0, "max": 250}),
    ("dlq_rate", RATE_UNIT, 1, steps((None, GREEN), (0.05, AMBER), (2, RED)), {"min": 0, "max": 250}),
    ("dlq_arrow", ARROW_UNIT, 1, steps((None, GREY), (0.05, RED)), {"min": 0, "max": 250}),
    ("raw_behind", SECONDS, 1, steps((None, GREEN), (5, AMBER), (15, RED)), {}),
    ("flink_behind", SECONDS, 1, steps((None, GREEN), (12, AMBER), (25, RED)), {}),
    ("freshness", SECONDS, 1, steps((None, GREEN), (5, RED)), {}),
    ("run_devices", "none", 0, steps((None, MUTED)), {}),
    ("dlq_run", "none", 0, steps((None, GREEN), (1, AMBER)), {}),
    ("replayed_run", "none", 0, steps((None, MUTED), (1, BLUE)), {}),
    ("run_id", "none", None, steps((None, MUTED)), {}),
]
MAPPINGS = {
    "connected": [{"type": "value", "options": {
        "0": {"text": "disconnected", "color": RED, "index": 0},
        "1": {"text": "connected", "color": GREEN, "index": 1}}}],
    "flink_state": [{"type": "value", "options": {
        "0": {"text": "DOWN", "color": RED, "index": 0},
        "1": {"text": "RESTORING", "color": AMBER, "index": 1},
        "2": {"text": "RUNNING", "color": GREEN, "index": 2}}}],
}


def canvas_overrides():
    out = []
    for name, unit, decimals, thresholds, extra in FIELDS:
        props = {"unit": unit, "thresholds": thresholds, "color": {"mode": "thresholds"}, **extra}
        if decimals is not None:
            props["decimals"] = decimals
        out.append(override(name, **props))
    for name, mapping in MAPPINGS.items():
        out.append(override(name, mappings=mapping, color={"mode": "thresholds"},
                            thresholds=steps((None, RED))))
    return out


# ------------------------------------------------------------------ canvas elements
def place(x, y, w, h):
    """Grid units to the percent placement of a Scale constraint."""
    return ({"left": round(100 * x / W, 3), "right": round(100 * (W - x - w) / W, 3),
             "top": round(100 * y / H, 3), "bottom": round(100 * (H - y - h) / H, 3)},
            {"horizontal": "scale", "vertical": "scale"})


def element(kind, name, x, y, w, h, config=None, background=None, border=None, **more):
    placement, constraint = place(x, y, w, h)
    el = {"type": kind, "name": name, "config": config or {}, "placement": placement,
          "constraint": constraint, "background": background or {"color": {"fixed": "transparent"}},
          "border": border or {"color": {"fixed": "transparent"}, "width": 0}, "connections": [],
          "links": [], "actions": []}
    el.update(more)
    return el


def text(name, x, y, w, h, fixed, size, color=TEXT, align="left", valign="middle"):
    return element("text", name, x, y, w, h, config={
        "text": {"mode": "fixed", "fixed": fixed}, "size": size, "color": {"fixed": color},
        "align": align, "valign": valign})


def value(name, x, y, w, h, field, size, align="left", coloured=True):
    """A field's formatted value; coloured=True takes the field's own thresholds."""
    colour = {"field": field, "fixed": TEXT} if coloured else {"fixed": TEXT}
    return element("metric-value", name, x, y, w, h, config={
        "text": {"mode": "field", "field": field, "fixed": ""}, "size": size,
        "color": colour, "align": align, "valign": "middle"})


def icon(name, x, y, size, path, color):
    return element("icon", name, x, y, size, size, config={
        "path": {"mode": "fixed", "fixed": f"img/icons/unicons/{path}.svg"},
        "fill": {"fixed": color}})


def arrow(target, field, src=(1, 0), dst=(-1, 0), dash=True):
    return {"source": {"x": src[0], "y": src[1]}, "target": {"x": dst[0], "y": dst[1]},
            "targetName": target, "path": "straight",
            "color": {"field": field, "fixed": GREY},
            # the arrowhead scales with the line, so the range stays narrow
            "size": {"field": field, "fixed": 2, "min": 1.5, "max": 3},
            "lineStyle": {"style": "dashed" if dash else "solid", "animate": dash},
            "direction": "forward", "vertices": []}


BOX_W, BOX_H, ROW_Y = 142, 108, 84
GAP = (W - 40 - 7 * BOX_W) / 6
STAGES = [
    # key, title, subtitle, icon, health field (colours the box), second line
    ("emulator", "Emulator", "wearables · TCP", "heart-rate", "src_rate", ("run_devices", "devices")),
    ("connector", "Connector", "reads the stream", "plug", "connected", ("src_rate", None)),
    ("raw", "raw-events", "Kafka topic", "layer-group", "raw_behind", None),
    ("validator", "Validator", "schema.json rules", "shield-check", "dlq_rate", ("valid_rate", "valid")),
    ("valid", "valid-events", "Kafka topic", "layer-group", "flink_behind", None),
    ("flink", "Flink", "dedupe · gaps", "bolt", "flink_state", ("flink_in_rate", "in")),
    ("db", "TimescaleDB", "live view freshness", "database", "freshness", ("stored_rate", "stored")),
]
HEALTH_LABEL = {"src_rate": "", "connected": "", "raw_behind": "behind", "dlq_rate": "to DLQ",
                "flink_behind": "behind", "flink_state": "", "freshness": "fresh"}
# Grafana 11.6 shows a hovered element's name as a tooltip header and has no switch to turn
# it off, so the names say what the colour measures. A box's name is also what its
# arrows point at (targetName).
MEANS = {
    "src_rate": "lines per second read from the stream (pulse_connector_lines_total)",
    "connected": "the connector's TCP connection (pulse_connector_connected)",
    "raw_behind": "seconds of events the validator is behind (its lag over the ingest rate)",
    "dlq_rate": "events per second sent to the DLQ (pulse_validator_events_total)",
    "flink_behind": "seconds of events Flink is behind (its lag, 30 s floor, over the ingest rate)",
    "flink_state": "TaskManager scraped and the job running (Flink's reporter)",
    "freshness": "now() - max(ts) in device_state: the live view's Freshness, 5 s budget",
}
NAME = {key: f"{title}: {MEANS[health]}" for key, title, _s, _i, health, _2 in STAGES}


def stage_box(i, key, title, sub, ico, health, second):
    x = 20 + i * (BOX_W + GAP)
    topic = key in ("raw", "valid")
    els = [
        element("rectangle", NAME[key], x, ROW_Y, BOX_W, BOX_H,
                config={"text": {"mode": "fixed", "fixed": ""}, "align": "center", "valign": "middle",
                        "color": {"fixed": TEXT}},
                background={"color": {"fixed": TOPIC_BG if topic else BOX_BG}},
                border={"color": {"field": health, "fixed": GREY}, "width": 2,
                        "radius": 30 if topic else 10}),
        element("rectangle", f"{title} (status bar)", x + 14, ROW_Y + 4, BOX_W - 28, 4,
                config={"text": {"mode": "fixed", "fixed": ""}, "align": "center", "valign": "middle",
                        "color": {"fixed": TEXT}},
                background={"color": {"field": health, "fixed": GREY}},
                border={"color": {"fixed": "transparent"}, "width": 0, "radius": 2}),
        icon(f"{title} (icon)", x + 12, ROW_Y + 16, 22, ico, MUTED),
        text(f"{title} (name)", x + 40, ROW_Y + 14, BOX_W - 46, 26, title, 15),
        text(f"{title}: {sub}", x + 12, ROW_Y + 40, BOX_W - 20, 18, sub, 11, MUTED),
        value(f"{title} now: {MEANS[health]}", x + 12, ROW_Y + 60, BOX_W - 20, 24, health, 17),
    ]
    if HEALTH_LABEL[health]:
        els.append(text(f"{title} ({HEALTH_LABEL[health]})", x + 12, ROW_Y + 60, BOX_W - 24, 24,
                        HEALTH_LABEL[health], 11, MUTED, align="right"))
    if second:
        field, label = second
        els.append(value(f"{title}: {label or 'events'} per second" if field != "run_devices"
                         else f"{title}: devices in this run (device_state)", x + 12, ROW_Y + 82, BOX_W - 20, 20, field, 12,
                         coloured=False))
        if label:
            els.append(text(f"{title} ({label})", x + 12, ROW_Y + 82, BOX_W - 24, 20, label, 11,
                            MUTED, align="right"))
    return x, els


# The arrow between stage i and i+1: its rate field, and where its label goes.
LINKS = ["a_src", "a_src", "a_validated", "a_valid", "a_flink_in", "a_stored"]

BUTTONS = [
    # path, label, colour, confirmation, what it runs (its hover header)
    ("/f1", "F1 · Inject bad data", "#b45309",
     "Inject F1: 50 corrupt events and a 15 s field rename?",
     "Runs: emulator POST /inject corrupt x50 and schema-change 15 s (drill.py F1)"),
    ("/f1/recover", "Recover F1 · replay", "#15803d",
     "Recover F1: add the renames to the alias map and replay the DLQ (ADR-0009)?",
     "Runs: the renames into aliases.json, then pulsectl dlq replay --reason missing_field"),
    ("/f2", "F2 · Kill Flink", "#b91c1c",
     "Kill F2: docker compose kill flink-taskmanager?",
     "Runs: docker compose kill flink-taskmanager (drill.py F2)"),
    ("/f2/recover", "Recover F2 · restart", "#15803d",
     "Recover F2: docker compose start flink-taskmanager?",
     "Runs: docker compose start flink-taskmanager; Flink restores its checkpoint"),
    ("/new-run", "New run", "#1d4ed8",
     "Start a new run? The per-run counts start again from 0.",
     "Runs: emulator POST /reset, then pulsectl run start --profile $DEMO_PROFILE"),
    ("/reset", "Reset", "#334155",
     "Reset: clear emulator failures, start the TaskManager, restore the alias map?",
     "Runs: emulator POST /reset, start the TaskManager, F1 renames out of aliases.json"),
]


def button(i, path, label, colour, confirm, runs):
    bw, gap, y = 196, 14, 346
    x = 20 + i * (bw + gap)
    return element(
        "rectangle", runs, x, y, bw, 46,
        config={"text": {"mode": "fixed", "fixed": label}, "size": 15, "align": "center",
                "valign": "middle", "color": {"fixed": "#ffffff"}},
        background={"color": {"fixed": colour}},
        border={"color": {"fixed": "rgba(255,255,255,0.25)"}, "width": 1, "radius": 8},
        actions=[{"type": "fetch", "title": label, "oneClick": True, "confirmation": confirm,
                  "fetch": {"method": "POST", "url": "${control}" + path, "body": "{}",
                            "headers": [["Content-Type", "application/json"]], "queryParams": []}}])


def legend(right, y):
    """Three coloured dots and their words, right-aligned at `right`."""
    out, x = [], right
    for word, c in reversed([("healthy", GREEN), ("degraded", AMBER), ("failing", RED)]):
        x -= 76
        out.append(text(f"Legend: {word}", x + 16, y, 60, 20, word, 12, MUTED))
        out.append(text(f"Legend: {word} (dot)", x, y, 14, 20, "●", 13, c))
        x -= 14
    return out


def canvas_elements():
    els = [
        text("Pulse · the pipeline, live (title)", 20, 10, 700, 34, "Pulse · the pipeline, live", 22),
        text("How to read it", 20, 42, 900, 22,
             "Each box is a stage. Its colour is its health, from Prometheus and TimescaleDB; "
             "each arrow is events per second.", 12, MUTED),
        text("Current run (label)", W - 350, 14, 300, 16, "current run", 11, MUTED, align="right"),
        value("Current run: the newest run_started in ingest_ledger", W - 350, 30, 300, 22, "run_id", 14,
              align="right", coloured=False),
        *legend(W - 20, 322),
    ]
    xs = []
    for i, stage in enumerate(STAGES):
        x, box = stage_box(i, *stage)
        xs.append(x)
        els += box
    by_name = {e["name"]: e for e in els}
    for i, field in enumerate(LINKS):
        src, dst = STAGES[i][0], STAGES[i + 1][0]
        by_name[NAME[src]]["connections"].append(arrow(NAME[dst], field))
        els.append(value(f"{STAGES[i][1]} to {STAGES[i + 1][1]}: events per second", xs[i] + BOX_W + 2, ROW_Y + BOX_H / 2 - 30, GAP - 4, 20,
                         field, 12, align="center"))

    # The DLQ under the validator, and the replay path back into raw-events (ADR-0009).
    vx, dlq_y = xs[3], ROW_Y + BOX_H + 44
    els += [
        element("rectangle", "DLQ: rows this run, each bad line once (dlq_events)", vx, dlq_y, BOX_W, 80,
                config={"text": {"mode": "fixed", "fixed": ""}, "align": "center", "valign": "middle",
                        "color": {"fixed": TEXT}},
                background={"color": {"fixed": BOX_BG}},
                border={"color": {"field": "dlq_run", "fixed": GREY}, "width": 2, "radius": 10}),
        icon("DLQ (icon)", vx + 12, dlq_y + 12, 20, "exclamation-triangle", MUTED),
        text("DLQ (name)", vx + 38, dlq_y + 9, BOX_W - 44, 26, "DLQ", 15),
        value("DLQ: rows this run (replays not counted)", vx + 12, dlq_y + 38, BOX_W - 20, 22, "dlq_run", 16),
        text("DLQ (this run)", vx + 12, dlq_y + 38, BOX_W - 24, 22, "this run", 11, MUTED, align="right"),
        value("DLQ: rows replayed by pulsectl dlq replay", vx + 12, dlq_y + 58, BOX_W - 20, 18, "replayed_run", 12, coloured=False),
        text("DLQ (replayed)", vx + 12, dlq_y + 58, BOX_W - 24, 18, "replayed", 11, MUTED,
             align="right"),
        value("Validator to DLQ: events per second", vx + BOX_W / 2 + 8, ROW_Y + BOX_H + 12, 90, 20, "dlq_arrow", 12),
        text("Replay: pulsectl dlq replay re-publishes the exact bytes to raw-events (ADR-0009)", xs[2] + BOX_W / 2 + 10, dlq_y + 16, xs[3] - xs[2] - BOX_W / 2 - 20, 20,
             "replay", 11, BLUE, align="center"),
    ]
    by_name = {e["name"]: e for e in els}
    by_name[NAME["validator"]]["connections"].append(arrow("DLQ: rows this run, each bad line once (dlq_events)", "dlq_arrow", src=(0, -1), dst=(0, 1)))
    replay = arrow(NAME["raw"], "replayed_run", src=(-1, 0), dst=(0, -1))
    replay["vertices"] = [{"x": 1, "y": 0}]      # left along the DLQ, then up into raw-events
    replay["lineStyle"] = {"style": "dotted", "animate": False}
    replay["size"] = {"fixed": 2, "min": 2, "max": 2}
    replay["color"] = {"fixed": BLUE}
    by_name["DLQ: rows this run, each bad line once (dlq_events)"]["connections"].append(replay)

    els.append(text("Failure drills (label)", 20, 322, 700, 20,
                    "Failure drills: one at a time, as REL-04 tests them. Each asks before it runs.",
                    12, MUTED))
    els += [button(i, *b) for i, b in enumerate(BUTTONS)]
    return els


def canvas_panel():
    return {
        "id": 1, "type": "canvas", "title": "", "transparent": True, "datasource": MIXED,
        "gridPos": {"h": 14, "w": 24, "x": 0, "y": 0},
        "targets": CANVAS_TARGETS,
        "fieldConfig": {"defaults": {"color": {"mode": "thresholds"},
                                     "thresholds": steps((None, TEXT))},
                        "overrides": canvas_overrides()},
        "options": {
            "inlineEditing": False, "showAdvancedTypes": True, "panZoom": False, "infinitePan": False,
            "root": {"type": "frame", "name": "Pipeline", "elements": canvas_elements(),
                     "background": {"color": {"fixed": "transparent"}},
                     "border": {"color": {"fixed": "transparent"}}, "constraint":
                         {"horizontal": "left", "vertical": "top"}, "placement": {}, "config": {},
                     "connections": []},
        },
    }


# ------------------------------------------------------------------ the other panels
def stat(pid, x, title, target, unit, thresholds, decimals=None, mappings=None, desc=""):
    defaults = {"unit": unit, "thresholds": thresholds, "color": {"mode": "thresholds"},
                "mappings": mappings or []}
    if decimals is not None:
        defaults["decimals"] = decimals
    return {"id": pid, "type": "stat", "title": title, "description": desc,
            "datasource": target["datasource"], "gridPos": {"h": 4, "w": 4, "x": x, "y": 14},
            "targets": [target], "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"colorMode": "background", "graphMode": "none", "justifyMode": "center",
                        "textMode": "value", "reduceOptions": {"calcs": ["lastNotNull"], "fields": "",
                                                               "values": False},
                        "orientation": "auto", "wideLayout": True}}


def stats():
    return [
        stat(2, 0, "Freshness (live view)", sql("A",
             "SELECT round(extract(epoch FROM now() - max(ts))::numeric, 1) AS \"Freshness\" "
             "FROM device_state"), SECONDS, steps((None, GREEN), (5, RED)), 1,
             desc="now() - max(ts), as the live view's Freshness. The budget is 5 s (M2)."),
        stat(3, 4, "End-to-end delay (p95, 1 min)", sql("A",
             "SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM stored_at - ts)) "
             "AS \"p95\" FROM telemetry WHERE ts > now() - interval '10 minutes' "
             "AND stored_at > now() - interval '1 minute' AND origin <> 'dlq_replay'"),
             SECONDS, steps((None, GREEN), (5, RED)), 2,
             desc="The trust view's end-to-end delay, bounded by ts so it reads minutes of rows. "
                  "Target: 5 s (M3)."),
        stat(4, 8, "Ingest rate", prom("A", "sum(rate(pulse_connector_lines_total[1m])) or on() vector(0)",
             "Ingest"), RATE_UNIT, steps((None, RED), (0.5, BLUE)), 0,
             desc="Lines per second from the source (the trust view's Ingest rate)."),
        stat(5, 12, "In the DLQ (this run)", sql("A",
             f"SELECT count(*) AS \"DLQ\" FROM dlq_events WHERE run_id = {CURRENT_RUN} "
             f"AND replay_of IS NULL"), "none", steps((None, GREEN), (1, AMBER)), 0,
             desc="Each bad line once (the trust view's DLQ by reason, summed)."),
        stat(6, 16, "Replayed from the DLQ (this run)", sql("A",
             f"SELECT count(*) AS \"Replayed\" FROM dlq_events WHERE run_id = {CURRENT_RUN} "
             f"AND replayed_at IS NOT NULL"), "none", steps((None, GREY), (1, BLUE)), 0,
             desc="DLQ rows `pulsectl dlq replay` sent back to raw-events (ADR-0009)."),
        stat(7, 20, "Unaccounted (must be 0)", prom("A",
             "(pulse_reconciliation_unexplained and on() "
             "(time() - pulse_reconciliation_last_pass_timestamp_seconds <= 120)) or on() vector(-1)",
             "Unaccounted"), "none", steps((None, GREEN), (1, RED)), 0,
             mappings=[{"type": "value", "options": {"-1": {"text": "stale", "color": AMBER}}}],
             desc="The last reconciliation pass (every 60 s). Stale when it is over 120 s old."),
    ]


def timeseries(pid, x, w, title, targets, unit, overrides, desc=""):
    return {"id": pid, "type": "timeseries", "title": title, "description": desc,
            "datasource": PROM, "gridPos": {"h": 9, "w": w, "x": x, "y": 18}, "targets": targets,
            "fieldConfig": {"defaults": {"unit": unit, "min": 0, "custom": {
                "lineWidth": 2, "fillOpacity": 8, "showPoints": "never", "spanNulls": False,
                "gradientMode": "opacity"}, "color": {"mode": "palette-classic"}},
                "overrides": overrides},
            "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "none"}}}


def colour(name, c):
    return override(name, color={"mode": "fixed", "fixedColor": c})


def range_prom(ref, expr, name):
    """A range query that reads 0, not a gap, while its source is down (F2)."""
    return {"refId": ref, "datasource": PROM, "expr": f"({expr}) or on() vector(0)", "legendFormat": name,
            "instant": False, "range": True}


def charts():
    flow = timeseries(8, 0, 10, "Events per second, stage by stage", [
        range_prom("A", "sum(rate(pulse_connector_lines_total[15s]))", "from the source"),
        range_prom("B", 'sum(rate(pulse_validator_events_total{result="valid"}[15s]))', "valid"),
        range_prom("C", 'sum(rate(pulse_validator_events_total{result="dlq"}[15s]))', "to the DLQ"),
        range_prom("D", 'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond'
                        '{operator_name="Sink:_telemetry"})', "stored by Flink"),
    ], RATE_UNIT, [colour("from the source", BLUE), colour("valid", GREEN),
                   colour("to the DLQ", RED), colour("stored by Flink", "#a78bfa")],
        desc="Annotations mark each button press; shaded bands are a failure until its recovery.")
    behind = timeseries(9, 10, 8, "Seconds behind the source", [
        range_prom("A", BEHIND.format(g=FLINK_GROUP), "Flink (valid-events)"),
        range_prom("B", BEHIND.format(g="pulse-validator"), "validator (raw-events)"),
    ], SECONDS, [colour("Flink (valid-events)", AMBER), colour("validator (raw-events)", BLUE)],
        desc="Consumer lag (the trust view's 30 s floor) over the ingest rate. F2 makes the Flink "
             "line climb one second per second, and recovery drains it.")
    log = {"id": 10, "type": "annolist", "title": "Demo log",
           "gridPos": {"h": 9, "w": 6, "x": 18, "y": 18},
           "options": {"onlyFromThisDashboard": False, "onlyInTimeRange": False, "tags": ["pulse-demo-log"],
                       "limit": 14, "showUser": False, "showTime": True, "showTags": False,
                       "navigateToPanel": False, "navigateBefore": "10m", "navigateAfter": "10m"}}
    return [flow, behind, log]


def dashboard():
    return {
        "uid": "pulse-demo", "title": "Pulse Demo · live pipeline", "tags": ["pulse", "demo"],
        "description": "REL-08: the Expo demo. The pipeline as a diagram, with the F1 and F2 drills "
                       "as buttons (docker-compose.demo.yml). Not one of the contract's views.",
        "editable": False, "graphTooltip": 1, "refresh": "2s", "schemaVersion": 39, "version": 1,
        "style": "dark", "time": {"from": "now-10m", "to": "now"},
        "timepicker": {"refresh_intervals": ["1s", "2s", "5s", "10s"]},
        "liveNow": False, "fiscalYearStartMonth": 0, "weekStart": "",
        "templating": {"list": [{
            "name": "control", "type": "constant", "hide": 2, "skipUrlSync": True,
            "label": "Demo control endpoint", "query": "http://localhost:9110",
            "description": "docker-compose.demo.yml publishes demo-control here (DEMO_CONTROL_PORT)."}]},
        "annotations": {"list": [
            {"builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True,
             "hide": True, "iconColor": "rgba(0, 211, 255, 1)", "name": "Annotations & Alerts",
             "type": "dashboard"},
            {"datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True, "hide": True,
             "iconColor": AMBER, "name": "Demo steps",
             "target": {"type": "tags", "tags": ["pulse-demo"], "matchAny": False, "limit": 200}},
            {"datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True, "hide": True,
             "iconColor": "rgba(239, 68, 68, 0.35)", "name": "Failure bands",
             "target": {"type": "tags", "tags": ["pulse-demo-band"], "matchAny": False, "limit": 50}},
        ]},
        "links": [
            {"title": "Live view", "type": "link", "url": "/d/pulse-live", "icon": "dashboard"},
            {"title": "Trust and health", "type": "link", "url": "/d/pulse-trust", "icon": "dashboard"},
        ],
        "panels": [canvas_panel(), *stats(), *charts()],
    }


def render():
    return json.dumps(dashboard(), indent=2, ensure_ascii=False) + "\n"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--check", action="store_true", help="exit 1 if the JSON is not current")
    a = ap.parse_args(argv)
    out = render()
    if a.check:
        if not OUT.exists() or OUT.read_text() != out:
            print(f"{OUT.name} is not current: run {pathlib.Path(__file__).name}", file=sys.stderr)
            return 1
        return 0
    OUT.write_text(out)
    print(f"wrote {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

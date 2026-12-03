#!/usr/bin/env python3
"""REL-08: writes dashboards/pipeline-demo.json, the Pulse Demo dashboard.

    python3 src/reliability-devops/demo/grafana/build_dashboard.py          # write it
    python3 src/reliability-devops/demo/grafana/build_dashboard.py --check  # CI: is it current?

The Canvas pipeline view has about 90 elements, and every one has a position. Writing
the JSON by hand makes a moved box a dozen edits, so edit this file and run it. The
JSON is committed, because Grafana provisions it as it is.

Design rules, so that a viewer at the Expo table reads it in a few seconds:
- Healthy is green: at rest every stage, arrow and value is green, so the viewer sees a
  pipeline that works. A failure turns its stages amber (bad data or falling behind) or
  red (failing), and blue while being fixed: green to red is the strongest signal we have.
  The legend at the top right says so.
- Each colour comes from the thresholds of the one field that measures the stage
  (STATE below). The queries are the trust view's where one exists (dashboards
  contract), so the two views cannot disagree.
- The canvas paints its own dark background, so it stays dark even for a viewer whose
  Grafana theme is light. The demo URL also sets &theme=dark for the other panels.
- The buttons sit under the part of the pipeline they act on: Run under the emulator,
  F1 under the validator and its quarantine, F2 under Flink.

Canvas text has a fixed size in pixels, while the boxes scale with the panel. The grid
below is the canvas at a 1280 x 720 window (the narrowest we support), so every text
fits there and has more room on a wider one.

Images are background images, not Canvas icon elements: Grafana 11.6 builds the canvas
again on every refresh, and the icon element loads its SVG after it appears, so an icon
blinks on every refresh. A background image is painted in the same frame, but it cannot
be recoloured, so this script writes each logo in the colour it is shown in
(GENERATED): the brand colours, and Kafka's near-black mark in the text colour. docker-compose.demo.yml serves icons/ at public/img/pulse-demo. The brand
marks in icons/src are simple-icons 16.38.1 (CC0), as on the poster.
"""
import argparse
import json
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent
OUT = HERE / "dashboards" / "pipeline-demo.json"
ICONS = HERE / "icons"
ICON_URL = "img/pulse-demo"                    # Grafana prefixes public/
PROM = {"type": "prometheus", "uid": "prometheus"}
PG = {"type": "grafana-postgresql-datasource", "uid": "timescaledb"}
MIXED = {"type": "datasource", "uid": "-- Mixed --"}
FLINK_GROUP = "prc-02-thin-slice"              # pulse_stack.FLINK_JOB

# ------------------------------------------------------------------ colours
# Greys: Grafana's own dark theme, so the canvas and the panels under it are one surface.
BG, TILE = "#111217", "#181B1F"                # page, panel
EDGE = "#333843"                               # an outline with no state (no data, or stale)
TEXT, LABEL, MUTED, FAINT = "#E4E7EC", "#A4ABB8", "#7C8492", "#4B515D"
FLOW = "#56A64B"                               # an arrow with events on it: healthy
LOG_EDGE = "#73BF69"                           # the heavy edge that marks an event log, healthy
# State: strong on outlines and arrows, lighter on text so it keeps its contrast.
AMBER, RED, BLUE = "#FF9830", "#F2495C", "#5794F2"
AMBER_T, RED_T, BLUE_T = "#FFB357", "#FF7383", "#8AB8FF"
# Healthy is green: at rest the pipeline shows that it works, and a failure turns a green
# stage amber or red. HEALTHY is an outline or an arrow, HEALTHY_T a value on a tile.
HEALTHY, HEALTHY_T = "#56A64B", "#8FD483"
# A tile is this fill over a backing rectangle in its state colour, so one field tints
# the whole tile: 18 % of the state colour shows through.
TILE_FILL = "rgba(24, 27, 31, 0.82)"
SIDE_FILL = "rgba(17, 18, 23, 0.86)"          # quarantine and reconciliation: off the main line

# ------------------------------------------------------------------ type (Inter, one weight)
T_TITLE, T_VALUE, T_NAME, T_SMALL, T_BUTTON = 22, 20, 13, 11, 13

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
# The last reconciliation pass (every 60 s); -1 when it is over 120 s old.
UNACCOUNTED = ("(pulse_reconciliation_unexplained and on() "
               "(time() - pulse_reconciliation_last_pass_timestamp_seconds <= 120)) or on() vector(-1)")
FRESHNESS = "SELECT round(extract(epoch FROM now() - max(ts))::numeric, 1) AS {name} FROM device_state"
# The trust view's end-to-end delay, bounded by ts so it reads minutes of rows, not the table.
P95 = ("SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM stored_at - ts)) "
       "AS {name} FROM telemetry WHERE ts > now() - interval '10 minutes' "
       "AND stored_at > now() - interval '1 minute' AND origin <> 'dlq_replay'")
EXPR = {
    "src_rate": RATE.format(m="pulse_connector_lines_total"),
    "connected": "max(pulse_connector_connected) or on() vector(0)",
    "raw_behind": BEHIND.format(g="pulse-validator"),
    "validated_rate": RATE.format(m="pulse_validator_events_total"),
    "valid_rate": RATE.format(m='pulse_validator_events_total{result="valid"}'),
    "dlq_rate": RATE.format(m='pulse_validator_events_total{result="dlq"}'),
    "flink_behind": BEHIND.format(g=FLINK_GROUP),
    # 2 running, 1 TaskManager up but the job not running yet, 0 TaskManager down
    "flink_state": '(min(up{job="flink"}) or on() vector(0)) * '
                   '(1 + ((max(flink_jobmanager_job_uptime) > bool 0) or on() vector(0)))',
    "flink_in_rate": 'sum(flink_taskmanager_job_task_operator_numRecordsOutPerSecond'
                     '{operator_name="Source:_valid_events"}) or on() vector(0)',
    "stored_rate": 'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond'
                   '{operator_name="Sink:_telemetry"}) or on() vector(0)',
    "unaccounted": UNACCOUNTED,
}
# A field has one set of thresholds, so where a stage's outline (or an arrow) needs other
# colours than its value, the canvas asks for a copy of the query under another name.
ARROW_COPY = {"src_rate_arrow": "src_rate", "dlq_arrow": "dlq_rate"}
STATE_OF = ["src_rate", "connected", "raw_behind", "dlq_rate", "flink_behind", "flink_state",
            "unaccounted"]
LOG_EDGE_OF = ["raw_behind", "flink_behind"]   # and the heavy edge of each Kafka log

CANVAS_TARGETS = (
    [prom(chr(65 + i), e, name) for i, (name, e) in enumerate(EXPR.items())]
    + [prom(f"C{i}", EXPR[src], name) for i, (name, src) in enumerate(ARROW_COPY.items())]
    + [prom(f"S{i}", EXPR[f], f"{f}_state") for i, f in enumerate(STATE_OF)]
    + [prom(f"E{i}", EXPR[f], f"{f}_edge") for i, f in enumerate(LOG_EDGE_OF)]
    + [sql("SQ1", FRESHNESS.format(name="freshness")),
       sql("SQ2", FRESHNESS.format(name="freshness_state")),
       sql("SQ3", P95.format(name="p95")),
       sql("SQ4", f"SELECT count(*) FILTER (WHERE replay_of IS NULL) AS dlq_run, "
                  f"count(*) FILTER (WHERE replayed_at IS NOT NULL) AS replayed_run, "
                  f"{CURRENT_RUN} AS run_id "
                  f"FROM dlq_events WHERE run_id = {CURRENT_RUN}")]
)


# ------------------------------------------------------------------ field config
def steps(*pairs):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in pairs]}


def override(name, **props):
    return {"matcher": {"id": "byName", "options": name},
            "properties": [{"id": k, "value": v} for k, v in props.items()]}


RATE_UNIT = "suffix: ev/s"
ARROW_UNIT = "suffix:/s"                       # "158/s": fits between two tiles
SECONDS = "suffix: s"                          # 0.2 s, not 200 ms: one unit across the diagram
ARROW = steps((None, RED), (0.5, FLOW))        # red when nothing flows
FIELDS = [
    # name, unit, decimals, thresholds (the colour of its text, or of its arrow), extra
    ("src_rate", RATE_UNIT, 0, steps((None, RED_T), (0.5, HEALTHY_T)), {}),
    ("src_rate_arrow", ARROW_UNIT, 0, ARROW, {}),
    ("validated_rate", ARROW_UNIT, 0, ARROW, {}),
    ("valid_rate", ARROW_UNIT, 0, ARROW, {}),
    ("flink_in_rate", ARROW_UNIT, 0, ARROW, {}),
    ("stored_rate", ARROW_UNIT, 0, ARROW, {}),
    # bad data going to quarantine is amber however much there is: the safety net working
    ("dlq_rate", "suffix: /s", 1, steps((None, HEALTHY_T), (0.05, AMBER_T)), {}),
    # the side arrow is quiet while nothing goes to quarantine, amber when bad data does
    ("dlq_arrow", ARROW_UNIT, 1, steps((None, FAINT), (0.05, AMBER)), {}),
    ("raw_behind", SECONDS, 1, steps((None, HEALTHY_T), (5, AMBER_T), (15, RED_T)), {}),
    ("flink_behind", SECONDS, 1, steps((None, HEALTHY_T), (12, AMBER_T), (25, RED_T)), {}),
    ("freshness", SECONDS, 1, steps((None, HEALTHY_T), (5, RED_T)), {}),
    ("p95", SECONDS, 2, steps((None, HEALTHY_T), (5, RED_T)), {}),
    ("dlq_run", "none", 0, steps((None, TEXT)), {}),
    ("replayed_run", "none", 0, steps((None, TEXT), (1, BLUE_T)), {}),
    ("run_id", "none", None, steps((None, MUTED)), {}),
    ("unaccounted", "none", 0, steps((None, MUTED), (0, HEALTHY_T), (1, RED_T)), {}),
]
MAPPINGS = {
    # "Offline", not "disconnected": it has to fit a tile at 1280 px
    "connected": [{"type": "value", "options": {
        "0": {"text": "Offline", "color": RED_T, "index": 0},
        "1": {"text": "Connected", "color": HEALTHY_T, "index": 1}}}],
    # restoring is the recovery, so it is blue
    "flink_state": [{"type": "value", "options": {
        "0": {"text": "Down", "color": RED_T, "index": 0},
        "1": {"text": "Restoring", "color": BLUE_T, "index": 1},
        "2": {"text": "Running", "color": HEALTHY_T, "index": 2}}}],
    # while nothing is stored (F2) there is no delay to show
    "p95": [{"type": "special", "options": {"match": "null", "result": {"text": "–", "color": MUTED, "index": 0}}}],
    "unaccounted": [{"type": "value", "options": {
        "-1": {"text": "stale", "color": MUTED, "index": 0}}}],
}
# The outline and tint of each tile. HEALTHY is "nothing wrong".
STATE = {
    "src_rate_state": steps((None, RED), (0.5, HEALTHY)),
    "connected_state": steps((None, RED), (1, HEALTHY)),
    "raw_behind_state": steps((None, HEALTHY), (5, AMBER), (15, RED)),
    "dlq_rate_state": steps((None, HEALTHY), (0.05, AMBER)),
    "flink_behind_state": steps((None, HEALTHY), (12, AMBER), (25, RED)),
    "flink_state_state": steps((None, RED), (1, BLUE), (2, HEALTHY)),
    "freshness_state": steps((None, HEALTHY), (5, RED)),
    "unaccounted_state": steps((None, EDGE), (0, HEALTHY), (1, RED)),   # stale (-1) stays grey
}
# A Kafka log's heavy edge: as its outline, but visible at rest.
STATE.update({f"{f}_edge": {"mode": "absolute", "steps": [
    {**st, "color": LOG_EDGE if st["color"] == HEALTHY else st["color"]} for st in STATE[f"{f}_state"]["steps"]]}
    for f in LOG_EDGE_OF})


def field_overrides(alias=None):
    """Overrides for every canvas field; alias maps another field name to a real one
    (the component sheet uses it to show each state side by side)."""
    out = []
    names = [(f, f) for f in [n for n, *_ in FIELDS] + list(MAPPINGS) + list(STATE)]
    names += list((alias or {}).items())
    seen = set()
    for name, base in names:
        if name in seen:
            continue
        seen.add(name)
        props = {"color": {"mode": "thresholds"}}
        spec = next((f for f in FIELDS if f[0] == base), None)
        if spec:
            _n, unit, decimals, thresholds, extra = spec
            props.update(unit=unit, thresholds=thresholds, **extra)
            if decimals is not None:
                props["decimals"] = decimals
        if base in STATE:
            props["thresholds"] = STATE[base]
        if base in MAPPINGS:
            props["mappings"] = MAPPINGS[base]
            props.setdefault("thresholds", steps((None, RED_T)))
        out.append(override(name, **props))
    return out


# ------------------------------------------------------------------ canvas primitives
# The canvas is drawn on a W x H grid, about its size in pixels at a 1280 x 720 window,
# and placed in percent, so it scales with the panel.
W, H = 1248, 410


def place(x, y, w, h, pin=None):
    """Grid units to the percent placement of a Scale constraint. pin="left" or "right"
    keeps the element that many pixels from that edge instead, for text that must stay
    next to other text (both have a fixed size) however wide the window is."""
    if pin == "left":
        return ({"left": x, "top": y, "width": w, "height": h}, {"horizontal": "left", "vertical": "top"})
    if pin == "right":
        return ({"right": W - x - w, "top": y, "width": w, "height": h},
                {"horizontal": "right", "vertical": "top"})
    return ({"left": round(100 * x / W, 3), "right": round(100 * (W - x - w) / W, 3),
             "top": round(100 * y / H, 3), "bottom": round(100 * (H - y - h) / H, 3)},
            {"horizontal": "scale", "vertical": "scale"})


def element(kind, name, x, y, w, h, config=None, background=None, border=None, pin=None, **more):
    placement, constraint = place(x, y, w, h, pin)
    el = {"type": kind, "name": name, "config": config or {}, "placement": placement,
          "constraint": constraint, "background": background or {"color": {"fixed": "transparent"}},
          "border": border or {"color": {"fixed": "transparent"}, "width": 0}, "connections": [],
          "links": [], "actions": []}
    el.update(more)
    return el


def colour(fixed, field=None):
    return {"field": field, "fixed": fixed} if field else {"fixed": fixed}


def box(name, x, y, w, h, fill="transparent", edge="transparent", width=0, radius=6, label="",
        size=T_NAME, color=TEXT, fill_field=None, edge_field=None, **more):
    """A rectangle; fill_field and edge_field take a field's colour (the fixed one without data)."""
    return element("rectangle", name, x, y, w, h,
                   config={"text": {"mode": "fixed", "fixed": label}, "size": size, "align": "center",
                           "valign": "middle", "color": {"fixed": color}},
                   background={"color": colour(fill, fill_field)},
                   border={"color": colour(edge, edge_field), "width": width, "radius": radius}, **more)


def text(name, x, y, w, h, fixed, size, color=TEXT, align="left", valign="middle", pin=None):
    return element("text", name, x, y, w, h, config={
        "text": {"mode": "fixed", "fixed": fixed}, "size": size, "color": {"fixed": color},
        "align": align, "valign": valign}, pin=pin)


def value(name, x, y, w, h, field, size, align="left", coloured=True, color=TEXT, valign="middle"):
    """A field's formatted value; coloured=True takes the field's own thresholds."""
    return element("metric-value", name, x, y, w, h, config={
        "text": {"mode": "field", "field": field, "fixed": ""}, "size": size,
        "color": colour(color, field if coloured else None), "align": align, "valign": valign})


def image(name, x, y, w, h, file):
    """A picture as a background image (see the module docstring: icon elements blink)."""
    return element("rectangle", name, x, y, w, h,
                   config={"text": {"mode": "fixed", "fixed": ""}, "align": "center",
                           "valign": "middle", "color": {"fixed": TEXT}},
                   background={"color": {"fixed": "transparent"}, "size": "contain",
                               "image": {"mode": "fixed", "fixed": f"{ICON_URL}/{file}"}})


def connection(target, field=None, fixed=FLOW, src=(1, 0), dst=(-1, 0), style="solid",
               direction="forward", width=2):
    return {"source": {"x": src[0], "y": src[1]}, "target": {"x": dst[0], "y": dst[1]},
            "targetName": target, "path": "straight", "color": colour(fixed, field),
            # fixed: the arrowhead scales with the line, and a thicker line reads as "more"
            "size": {"fixed": width, "min": width, "max": width},
            "lineStyle": {"style": style, "animate": False},
            "direction": direction, "vertices": []}


# ------------------------------------------------------------------ components
TILE_W, TILE_H, PAD = 136, 94, 12
SIDE_H = 82


def stage_node(name, title, x, y, field, caption, state, logo, log=False):
    """One stage: its name and logo, one value, and what the value is.

    log=True marks a Kafka topic with a heavy left edge, as the poster does; the edge takes
    the state colour too."""
    w, h = TILE_W, TILE_H
    els = [
        # the state colour, under a fill that lets 18 % of it through
        box(f"{title}: state colour", x + 1, y + 1, w - 2, h - 2, fill=EDGE, fill_field=state, radius=7),
        box(name, x, y, w, h, fill=TILE_FILL, edge=EDGE, edge_field=state, width=1.5, radius=8),
    ]
    if log:
        # a line down the straight part of the left border, from the backing to the tile
        # (a connection: a rectangle cannot be this thin)
        els[0]["connections"].append(connection(name, state.replace("_state", "_edge"), LOG_EDGE,
                                                src=(-1, 0.72), dst=(-1, -0.72), direction="none", width=4))
    els += [
        text(f"{title}: stage", x + PAD, y + 9, w - 2 * PAD - 22, 20, title, T_NAME, LABEL),
        image(f"{title}: logo", x + w - PAD - 16, y + 11, 16, 16, logo),
        value(f"{title} now: {MEANS.get(field, field)}", x + PAD, y + 34, w - 2 * PAD, 28, field, T_VALUE,
              valign="bottom"),
        text(f"{title}: {caption}", x + PAD, y + 64, w - 2 * PAD, 18, caption, T_SMALL, MUTED),
    ]
    return els


def side_node(name, title, x, y, state, columns):
    """Quarantine or reconciliation: off the main line, so it has no fill at rest.
    columns: (field, caption) pairs, side by side."""
    w, h = TILE_W, SIDE_H
    els = [box(f"{title}: state colour", x + 1, y + 1, w - 2, h - 2, fill=EDGE, fill_field=state, radius=7),
           box(name, x, y, w, h, fill=SIDE_FILL, edge=EDGE, edge_field=state, width=1.5, radius=8),
           text(f"{title}: node", x + PAD, y + 10, w - 2 * PAD, 20, title, T_NAME, LABEL)]
    cw = (w - 2 * PAD) / len(columns)
    for i, (field, caption) in enumerate(columns):
        cx, align = x + PAD + i * cw, "left" if i == 0 else "right"
        els += [value(f"{title} now: {MEANS.get(field, field)}", cx, y + 32, cw, 28, field, T_VALUE, align=align,
                      valign="bottom"),
                text(f"{title}: {caption}", cx, y + 60, cw, 16, caption, T_SMALL, MUTED, align=align)]
    return els


def flow(source, target, field, label_box, align="center"):
    """An arrow between two elements and its events per second, both coloured by field."""
    source["connections"].append(connection(target["name"], field))
    x, y, w, h = label_box
    return value(f"{source['name'].split(':')[0]} to {target['name'].split(':')[0]}: events per second",
                 x, y, w, h, field, T_SMALL, align=align)


def span(name, x0, x1, y, field, caption):
    """A dimension line from x0 to x1, with its measure in the middle: the end-to-end
    delay spans the pipeline from the wearable to the database. Lines are connections (a
    rectangle has a minimum size), and connections are drawn over every element, so the
    line is two halves with the label between them."""
    c, half = (x0 + x1) / 2, 104
    ends = [box(f"{name}: from the wearable", x0, y - 4, 8, 8),
            box(f"{name}: label, left", c - half, y - 4, 8, 8),
            box(f"{name}: label, right", c + half - 8, y - 4, 8, 8),
            box(f"{name}: to the database", x1 - 8, y - 4, 8, 8)]
    ends[0]["connections"].append(connection(ends[1]["name"], fixed=FAINT, src=(-1, 0), dst=(-1, 0),
                                             direction="reverse", width=1))
    ends[2]["connections"].append(connection(ends[3]["name"], fixed=FAINT, src=(1, 0), dst=(1, 0),
                                             direction="forward", width=1))
    return ends + [value(name, c - half + 4, y - 10, half - 8, 20, field, T_NAME, align="right"),
                   text(f"{name} (label)", c + 4, y - 10, half - 8, 20, caption, T_SMALL, MUTED)]


BUTTON_H = 32
# fill, outline, label: quiet at rest, each kind of step in the poster's colour for it
STYLES = {"f1": ("#1F1A13", "#6E4E26", "#F2C487"),
          "f2": ("#201518", "#74303A", "#F4A3AD"),
          "recover": ("#141B26", "#2E5491", "#A9C6FF"),
          "new": ("#262A31", "#3B414C", TEXT),
          "reset": ("transparent", "#3B414C", LABEL)}


def button(path, label, style, confirm, runs, x, y, w):
    """A button is a rectangle with a fetch action. Its name is the hover header, so it
    says what the button runs."""
    fill, edge, colour_ = STYLES[style]
    return box(runs, x, y, w, BUTTON_H, fill=fill, edge=edge, width=1, radius=6, label=label,
               size=T_BUTTON, color=colour_,
               actions=[{"type": "fetch", "title": label, "oneClick": True, "confirmation": confirm,
                         "fetch": {"method": "POST", "url": "${control}" + path, "body": "{}",
                                   "headers": [["Content-Type", "application/json"]],
                                   "queryParams": []}}])


def chip(name, x, y, label, fill, color, w=24):
    return box(name, x, y, w, 18, fill=fill, radius=4, label=label, size=T_SMALL, color=color)


# ------------------------------------------------------------------ the pipeline
MEANS = {
    # Grafana 11.6 shows a hovered element's name as a tooltip header and has no switch to
    # turn it off, so the names say what each number is.
    "src_rate": "lines per second read from the stream (pulse_connector_lines_total)",
    "connected": "the connector's TCP connection (pulse_connector_connected)",
    "raw_behind": "seconds of events the validator is behind (its lag over the ingest rate)",
    "dlq_rate": "events per second sent to quarantine (pulse_validator_events_total)",
    "flink_behind": "seconds of events Flink is behind (its lag, 30 s floor, over the ingest rate)",
    "flink_state": "TaskManager scraped and the job running (Flink's reporter)",
    "freshness": "now() - max(ts) in device_state: the live view's Freshness, 5 s budget",
    "p95": "end-to-end delay, 95th percentile, last minute (stored_at - ts), 5 s target",
    "dlq_run": "rows this run, each bad line once (dlq_events)",
    "replayed_run": "rows replayed by pulsectl dlq replay this run",
    "unaccounted": "events no outcome explains, from the last pass every 60 s (must be 0)",
}
STAGES = [
    # key, name, value field, caption, state field, logo, is an event log
    ("emulator", "Emulator", "src_rate", "streamed", "src_rate_state", "logo-emulator.svg", False),
    ("connector", "Connector", "connected", "TCP stream", "connected_state", "logo-python.svg", False),
    ("raw", "Raw log", "raw_behind", "backlog", "raw_behind_state", "logo-kafka.svg", True),
    ("validator", "Validator", "dlq_rate", "to quarantine", "dlq_rate_state", "logo-python.svg", False),
    ("clean", "Clean log", "flink_behind", "backlog", "flink_behind_state", "logo-kafka.svg", True),
    ("flink", "Flink", "flink_state", "stream job", "flink_state_state", "logo-flink.svg", False),
    ("db", "Database", "freshness", "freshness", "freshness_state", "logo-timescale.svg", False),
]
NAME = {key: f"{title}: {MEANS[f]}" for key, title, f, *_ in STAGES}
QUARANTINE = "Quarantine: bad events kept with their reason (dlq_events), this run"
RECON = "Reconciliation: every event checked against the emulator's record"
# The rate on each arrow, from the stage it leaves.
LINKS = ["src_rate_arrow", "src_rate_arrow", "validated_rate", "valid_rate", "flink_in_rate", "stored_rate"]

M = 24                                         # the canvas's side margin
GAP = (W - 2 * M - 7 * TILE_W) / 6             # an arrow's length
COL = [M + i * (TILE_W + GAP) for i in range(7)]
HEAD_Y, SPAN_Y, ROW_Y = 14, 64, 86
SIDE_Y = ROW_Y + TILE_H + 38
BAR_Y = SIDE_Y + SIDE_H + 24                   # the buttons' labels; the buttons are under them


def header():
    """The title at the left and the colour key at the right, pinned in pixels to their
    edge, so each word stays next to the one before it at any width."""
    out = [text("Pulse (title)", M, HEAD_Y, 80, 30, "Pulse", T_TITLE, TEXT, valign="bottom", pin="left"),
           text("Pulse: a pipeline for wearable telemetry where every event is accounted for", M + 68, HEAD_Y + 1, 460, 30,
                "a pipeline for wearable telemetry where every event is accounted for", T_NAME, MUTED, valign="bottom", pin="left")]
    x = W - M
    for word, c, w in reversed([("healthy", HEALTHY, 46), ("bad data or behind", AMBER, 112),
                                ("failing", RED, 42), ("recovering", BLUE, 64)]):
        x -= w
        out += [text(f"Key: {word}", x, HEAD_Y + 12, w, 18, word, T_SMALL, MUTED, pin="right"),
                box(f"Key: {word} (swatch)", x - 14, HEAD_Y + 17, 8, 8, fill=c, radius=2, pin="right")]
        x -= 24
    return out


def canvas_elements():
    els = header() + span("End to end delay: " + MEANS["p95"], COL[0], COL[6] + TILE_W, SPAN_Y, "p95",
                          "end to end, p95")
    tiles = {}
    for i, (key, title, field, caption, state, logo, log) in enumerate(STAGES):
        node = stage_node(NAME[key], title, COL[i], ROW_Y, field, caption, state, logo, log)
        tiles[key] = node[1]
        els += node
    keys = [s[0] for s in STAGES]
    labels = []
    for i, field in enumerate(LINKS):
        labels.append(flow(tiles[keys[i]], tiles[keys[i + 1]], field,
                           (COL[i] + TILE_W, ROW_Y + TILE_H / 2 - 20, GAP, 16)))

    # Quarantine under the validator, and the replay back into the raw log (ADR-0009).
    vx, rx = COL[3], COL[2]
    quarantine = side_node(QUARANTINE, "Quarantine", vx, SIDE_Y, "dlq_rate_state",
                           [("dlq_run", "held"), ("replayed_run", "replayed")])
    recon = side_node(RECON, "Reconciliation", COL[6], SIDE_Y, "unaccounted_state",
                      [("unaccounted", "unaccounted")])
    els += quarantine + recon
    labels.append(flow(tiles["validator"], quarantine[1], "dlq_arrow",
                       (vx + TILE_W / 2 + 16, ROW_Y + TILE_H + 12, 60, 16), align="left"))
    tiles["validator"]["connections"][-1].update(source={"x": 0, "y": -1}, target={"x": 0, "y": 1})
    replay = connection(NAME["raw"], fixed=MUTED, src=(-1, 0), dst=(0, -1), style="dashed", width=1.5)
    replay["vertices"] = [{"x": 1, "y": 0}]      # left along the quarantine, then up into the raw log
    quarantine[1]["connections"].append(replay)
    els.append(text("Replay: pulsectl dlq replay re-publishes the exact bytes to the raw log (ADR-0009)",
                    rx + TILE_W / 2 + 8, SIDE_Y + SIDE_H / 2 - 20, vx - rx - TILE_W / 2 - 14, 16,
                    "replay after a fix", T_SMALL, MUTED))
    # reconciliation reads the store; a dashed line, not a flow
    recon[1]["connections"].append(connection(NAME["db"], fixed=FAINT, src=(0, 1), dst=(0, -1),
                                              style="dashed", direction="none", width=1.5))
    els += labels
    els += controls()
    return els


# ------------------------------------------------------------------ the buttons
GROUPS = [
    # first column, chip (label, fill, colour), what it is about
    (0, ("Run", "#2A2E36", LABEL, 32), None),
    (2, ("F1", "#3A2A14", AMBER_T, 24), "When bad data arrives"),
    (4, ("F2", "#3B1A20", RED_T, 24), "When the processor crashes"),
]
BUTTONS = [
    # path, group, label, style, confirmation, what it runs (its hover header)
    ("/new-run", 0, "New run", "new",
     "Start a new run? The per-run counts start again from 0.",
     "Runs: emulator POST /reset, then pulsectl run start --profile $DEMO_PROFILE"),
    ("/reset", 0, "Reset", "reset",
     "Reset: clear emulator failures, start the TaskManager, restore the alias map?",
     "Runs: emulator POST /reset, start the TaskManager, F1 renames out of aliases.json"),
    ("/f1", 1, "Inject bad data", "f1",
     "Inject F1: 50 corrupt events and a 15 s field rename?",
     "Runs: emulator POST /inject corrupt x50 and schema-change 15 s (drill.py F1)"),
    ("/f1/recover", 1, "Map fields and replay", "recover",
     "Recover F1: add the renames to the alias map and replay the DLQ (ADR-0009)?",
     "Runs: the renames into aliases.json, then pulsectl dlq replay --reason missing_field"),
    ("/f2", 2, "Kill Flink", "f2",
     "Kill F2: docker compose kill flink-taskmanager?",
     "Runs: docker compose kill flink-taskmanager (drill.py F2)"),
    ("/f2/recover", 2, "Restart Flink", "recover",
     "Recover F2: docker compose start flink-taskmanager?",
     "Runs: docker compose start flink-taskmanager; Flink restores its checkpoint"),
]
BUTTON_GAP = 10


def controls():
    """Three groups of two buttons, each under the two stages it acts on."""
    out, gw = [], 2 * TILE_W + GAP
    bw = (gw - BUTTON_GAP) / 2
    for gi, (col, (word, fill, colour_, cw), about) in enumerate(GROUPS):
        x = COL[col]
        out.append(chip(f"Buttons: {word}", x, BAR_Y, word, fill, colour_, cw))
        if about:
            out.append(text(f"Buttons: {word}, {about.lower()}", x + cw + 8, BAR_Y, gw - cw - 8, 18,
                            about, 12, LABEL))
        else:                                    # the run the counts belong to
            out.append(value("Current run: the newest run_started in ingest_ledger", x + cw + 8, BAR_Y,
                             gw - cw - 8, 18, "run_id", 12, coloured=False, color=MUTED))
        for slot, (path, _g, label, style, confirm, runs) in enumerate(b for b in BUTTONS if b[1] == gi):
            out.append(button(path, label, style, confirm, runs, x + slot * (bw + BUTTON_GAP),
                              BAR_Y + 26, bw))
    return out


# ------------------------------------------------------------------ pictures this script draws
def mono(src, fill=MUTED):
    """A simple-icons mark (one path, one fill) in the grey it is shown in."""
    svg = (ICONS / "src" / src).read_text()
    start = svg.index('fill="') + 6
    return svg[:start] + fill + svg[svg.index('"', start):]


def brand(src):
    """A simple-icons mark in its brand colour, as on the poster."""
    return (ICONS / "src" / src).read_text()


def emulator_svg():
    """The poster's emulator mark, a box with a heartbeat on its face, in the same grey."""
    return ('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24">'
            f'<rect x="2.5" y="4.5" width="19" height="15" rx="3" fill="none" stroke="{MUTED}" stroke-width="1.8"/>'
            f'<path d="M5.5 12.5h3l1.6-3.6 2.6 7 1.8-3.4h4" fill="none" stroke="{MUTED}" stroke-width="1.8" '
            'stroke-linejoin="round" stroke-linecap="round"/></svg>\n')


GENERATED = {
    "logo-emulator.svg": emulator_svg,
    "logo-python.svg": lambda: brand("python.svg"),
    "logo-kafka.svg": lambda: mono("apachekafka.svg", TEXT),
    "logo-flink.svg": lambda: brand("apacheflink.svg"),
    "logo-timescale.svg": lambda: brand("timescale.svg"),
}


def images(obj):
    """Every file under ICON_URL that the dashboard shows."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == "fixed" and isinstance(v, str) and v.startswith(ICON_URL + "/"):
                yield v.rsplit("/", 1)[1]
            else:
                yield from images(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from images(v)


def canvas_panel(elements=None, targets=None, alias=None, pid=1, grid=None):
    return {
        "id": pid, "type": "canvas", "title": "", "transparent": True, "datasource": MIXED,
        "gridPos": grid or {"h": CANVAS_ROWS, "w": 24, "x": 0, "y": 0},
        "targets": targets or CANVAS_TARGETS,
        "fieldConfig": {"defaults": {"color": {"mode": "thresholds"}, "thresholds": steps((None, TEXT))},
                        "overrides": field_overrides(alias)},
        "options": {
            "inlineEditing": False, "showAdvancedTypes": True, "panZoom": False, "infinitePan": False,
            "root": {"type": "frame", "name": "Pipeline", "elements": elements or canvas_elements(),
                     # its own background: dark whatever the viewer's theme
                     "background": {"color": {"fixed": BG}},
                     "border": {"color": {"fixed": "transparent"}}, "constraint":
                         {"horizontal": "left", "vertical": "top"}, "placement": {}, "config": {},
                     "connections": []},
        },
    }


# ------------------------------------------------------------------ the panels under it
# The demo URL fits the panels to the window (&autofitpanels), so only the ratio of rows matters.
CANVAS_ROWS, LOWER_ROWS = 14, 7


def timeseries(pid, x, w, title, targets, unit, overrides, desc=""):
    return {"id": pid, "type": "timeseries", "title": title, "description": desc,
            "datasource": PROM, "gridPos": {"h": LOWER_ROWS, "w": w, "x": x, "y": CANVAS_ROWS},
            "targets": targets,
            "fieldConfig": {"defaults": {"unit": unit, "min": 0, "custom": {
                "lineWidth": 1.5, "fillOpacity": 0, "showPoints": "never", "spanNulls": False,
                "axisBorderShow": False, "axisSoftMax": None}, "color": {"mode": "fixed", "fixedColor": MUTED}},
                "overrides": overrides},
            "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "none"}}}


def series(name, c):
    """c may be "text": Grafana's text colour in the viewer's theme, so the main line shows
    on a light theme too (the panels under the canvas follow the theme)."""
    return override(name, color={"mode": "fixed", "fixedColor": c})


def range_prom(ref, expr, name):
    """A range query that reads 0, not a gap, while its source is down (F2)."""
    return {"refId": ref, "datasource": PROM, "expr": f"({expr}) or on() vector(0)", "legendFormat": name,
            "instant": False, "range": True}


def lower_panels():
    # greys at rest, as on the diagram; only quarantine has a colour, and it is 0 at rest
    flow_ = timeseries(8, 0, 8, "Events per second", [
        range_prom("A", "sum(rate(pulse_connector_lines_total[15s]))", "from the source"),
        range_prom("B", 'sum(rate(pulse_validator_events_total{result="valid"}[15s]))', "valid"),
        range_prom("D", 'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond'
                        '{operator_name="Sink:_telemetry"})', "stored"),
        range_prom("C", 'sum(rate(pulse_validator_events_total{result="dlq"}[15s]))', "to quarantine"),
    ], "short", [series("from the source", MUTED), series("valid", BLUE), series("stored", HEALTHY),
                   # grey at rest, amber once bad data flows (from 2/s, so a line at 0 stays grey)
                   override("to quarantine", color={"mode": "thresholds"},
                            thresholds=steps((None, FAINT), (2, AMBER)), **{"custom.gradientMode": "scheme"})],
        desc="Each button press is a line; a failure is a red band until its recovery.")
    behind = timeseries(9, 8, 7, "Seconds behind the source", [
        range_prom("A", BEHIND.format(g=FLINK_GROUP), "Flink, on the clean log"),
        range_prom("B", BEHIND.format(g="pulse-validator"), "validator, on the raw log"),
    ], SECONDS, [series("Flink, on the clean log", HEALTHY), series("validator, on the raw log", BLUE)],
        desc="Consumer lag (the trust view's 30 s floor) over the ingest rate. F2 makes the Flink "
             "line climb one second per second, and recovery drains it.")
    log = {"id": 10, "type": "annolist", "title": "Demo log",
           "description": "Every button press, what the pipeline did, and why a press was refused.",
           "gridPos": {"h": LOWER_ROWS, "w": 9, "x": 15, "y": CANVAS_ROWS},
           "options": {"onlyFromThisDashboard": False, "onlyInTimeRange": False, "tags": ["pulse-demo-log"],
                       "limit": 14, "showUser": False, "showTime": True, "showTags": False,
                       "navigateToPanel": False, "navigateBefore": "10m", "navigateAfter": "10m"}}
    return [flow_, behind, log]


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
             "iconColor": LABEL, "name": "Demo steps",
             "target": {"type": "tags", "tags": ["pulse-demo"], "matchAny": False, "limit": 200}},
            {"datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True, "hide": True,
             "iconColor": "rgba(242, 73, 92, 0.18)", "name": "Failure bands",
             "target": {"type": "tags", "tags": ["pulse-demo-band"], "matchAny": False, "limit": 50}},
        ]},
        "links": [
            {"title": "Live view", "type": "link", "url": "/d/pulse-live", "icon": "dashboard"},
            {"title": "Trust and health", "type": "link", "url": "/d/pulse-trust", "icon": "dashboard"},
        ],
        "panels": [canvas_panel(), *lower_panels()],
    }


def render():
    return json.dumps(dashboard(), indent=2, ensure_ascii=False) + "\n"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--check", action="store_true", help="exit 1 if the JSON is not current")
    a = ap.parse_args(argv)
    files = {OUT: render(), **{ICONS / n: draw() for n, draw in GENERATED.items()}}
    if a.check:
        stale = [p.name for p, text in files.items() if not p.exists() or p.read_text() != text]
        missing = sorted(set(images(dashboard())) - {p.name for p in ICONS.glob("*.svg")} - set(GENERATED))
        if stale or missing:
            print(f"not current: {', '.join(stale + missing)}: run {pathlib.Path(__file__).name}",
                  file=sys.stderr)
            return 1
        return 0
    for p, text in files.items():
        p.write_text(text)
    print(f"wrote {OUT} and {', '.join(GENERATED)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

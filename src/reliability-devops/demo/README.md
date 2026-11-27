# The Expo demo: the pipeline, live, with failure buttons (REL-08)

One Grafana dashboard, **Pulse Demo · live pipeline**. It shows the pipeline as a
diagram that changes colour with its health, and it has buttons that run the two
drilled failures (F1, F2) and their recovery steps in front of an audience.

```bash
make demo        # the core stack + demo-control + the Pulse Demo dashboard
make demo-run    # a fresh soak-200 run (or press New run on the dashboard)
open "http://localhost:3000/d/pulse-demo?kiosk"      # admin/admin; Esc leaves kiosk mode
make demo-off    # back to the core stack: demo-control stopped, Grafana without the demo
```

> **Not part of the dashboards contract.** The [dashboards contract](../../../docs/contracts/dashboards.md)
> is the whole dashboard, and its scope changes only through a decision-log row the
> partner signs. Until then, the demo is an opt-in override (`docker-compose.demo.yml`).
> `make up` runs the core stack exactly as before, without this dashboard.

## What is on the screen

```
 Emulator ─▶ Connector ─▶ raw-events ─▶ Validator ─▶ valid-events ─▶ Flink ─▶ TimescaleDB
                              ▲             │
                              └── replay ── DLQ
 [F1 · Inject bad data] [Recover F1] [F2 · Kill Flink] [Recover F2] [New run] [Reset]
 Freshness · End-to-end p95 · Ingest rate · In the DLQ · Replayed · Unaccounted
 Events per second by stage │ Seconds behind the source │ Demo log
```

- **Each box is a stage.** Its border, top bar and big value take the colour of the one
  number that says whether the stage is healthy. Hover a box to see which number it is.

  | Box | Its number | Green | Amber | Red |
  |---|---|---|---|---|
  | Emulator | lines/s from the stream | > 0 | | 0 |
  | Connector | `pulse_connector_connected` | connected | | disconnected |
  | raw-events | seconds the validator is behind | < 5 s | < 15 s | more |
  | Validator | events/s to the DLQ | 0 | > 0 | ≥ 2/s |
  | valid-events | seconds Flink is behind (30 s floor) | < 12 s | < 25 s | more |
  | Flink | TaskManager scraped × job running | RUNNING | RESTORING | DOWN |
  | TimescaleDB | the live view's Freshness | ≤ 5 s | | > 5 s |
  | DLQ | rows this run | 0 | > 0 | |

- **Each arrow is events per second** between two stages. It turns red at 0.
- **The stats** reuse the trust view's queries. Two differences: they follow the
  current run, not a Run filter, and End-to-end p95 also bounds `ts` to the last
  10 minutes, so the query reads minutes of rows.
- **The demo log** lists every button press and what the pipeline did. It also
  shows the reason when a press was refused. The time series show the same steps
  as dashed lines, and each failure is a shaded band until it recovers.

## The buttons

Each button asks for a confirmation first. Only one failure runs at a time, as the
drills test them ([REL-04](../drills/drill.py)). A second failure is refused until the
first one is recovered or Reset is pressed. Hover a button to see what it runs.

| Button | What it runs | What the audience sees |
|---|---|---|
| **F1 · Inject bad data** | emulator `POST /inject`: 50 corrupt events (mixed) and a 15 s field rename | The validator and the DLQ arrow turn red, and the DLQ count climbs. For the 15 s of the rename, every event is renamed, so the live view has nothing new and Freshness turns red too. |
| **Recover F1 · replay** | ADR-0009's operator steps: the two renames into `aliases.json`, then `pulsectl dlq replay --run <run> --reason missing_field`. Afterwards it puts `aliases.json` back, as `make f1` does. It waits for the rename to end first. | Replayed climbs. The 50 corrupt events stay in the DLQ, as they should. The log gives the replayed count and the time. |
| **F2 · Kill Flink** | `docker compose kill flink-taskmanager` | Flink is DOWN within one scrape (5 s). TimescaleDB and the two arrows into it turn red, and "seconds behind" climbs by about one second every second. The log records when the live view went stale and when the lag passed two checkpoints. |
| **Recover F2 · restart** | `docker compose start flink-taskmanager`. It is refused until F2 has shown (the live view stale), as the drill waits for detection: right after the kill, the job still reads RUNNING. | RESTORING, then RUNNING. Flink restores its checkpoint, and the arrows show the catch-up burst. Once the live view is fresh, the log checks storage: events missing and events stored twice, across every device, from just before the kill. |
| **New run** | emulator `POST /reset`, then `pulsectl run start --profile $DEMO_PROFILE` | The per-run counts start again from 0 |
| **Reset** | emulator `POST /reset`; it starts the TaskManager if it is down, and takes the F1 renames out of `aliases.json` if a recovery left them there | Everything back to normal. Reset is always allowed. |

Unaccounted can rise during F2 and comes back to 0 at the next reconciliation pass
(every 60 s), as the [dashboards contract](../../../docs/contracts/dashboards.md) says.
For the measured detection and recovery times, see benchmarks REL-06-F1 and REL-06-F2
([benchmarks](../../../docs/benchmarks.md#tests)). The demo log prints this run's times.

## A 5-minute script

| Time | Do | Say |
|---|---|---|
| 0:00 | The dashboard in kiosk mode, a run going | Walk the diagram left to right: 200 wearables, one TCP stream, two Kafka topics, the validator, Flink, TimescaleDB. Everything is green, and every arrow is live. |
| 0:45 | **F1 · Inject bad data**, Confirm | Bad lines do not stop the pipeline. They go to the DLQ, with their reason. The demo log has the detection time. |
| 1:45 | **Recover F1 · replay**, Confirm | The operator maps the renamed fields and replays. The replayed rows are stored, and the corrupt ones stay in the DLQ. |
| 2:30 | **F2 · Kill Flink**, Confirm | Flink is gone. The live view goes stale, and the lag grows by one second every second. |
| 3:30 | **Recover F2 · restart**, Confirm | Flink restores its checkpoint and catches up. Wait for the log: 0 missing, 0 stored twice. |
| 4:30 | Point at Unaccounted | Reconciliation checks every expected event, and the count is back to 0 (within 60 s). |

Before the session, press **New run**, so the per-run counts start at 0.

## How it works

```mermaid
sequenceDiagram
    participant B as Browser (Grafana page)
    participant G as Grafana
    participant C as demo-control :9110
    participant S as The stack
    B->>B: button: confirm dialog
    B->>C: OPTIONS /f2 (CORS preflight, Origin: Grafana)
    C-->>B: 204, allowed
    B->>C: POST /f2 (X-Grafana-Action: 1)
    C->>S: Docker API: kill pulse-flink-taskmanager
    C->>G: annotation "F2 · Flink TaskManager killed"
    C-->>B: 200 (toast: API call was successful)
    loop every second, in the background
        C->>S: freshness (SQL), lag (Prometheus)
        C->>G: annotation "F2 · detected after …"
    end
```

- **`control.py`** is a stdlib HTTP server on the `pulse-py` image. It imports `drill.py`
  and the bench helpers, so its F1 and F2 steps, constants and checks are the drills'
  own. It talks to the emulator, Prometheus, the Flink REST API, TimescaleDB, Grafana's
  annotation API and, for the three calls below, the Docker socket.
- **`grafana/build_dashboard.py`** writes `grafana/dashboards/pipeline-demo.json`. Edit
  the script and run it; never edit the JSON. A unit test fails if they differ, if a
  canvas element names a field no query returns, or if a button is not on the control's
  allowlist.
- **`docker-compose.demo.yml`** adds `demo-control`, turns on Grafana's `vizActions`
  feature flag (Canvas actions are behind it in 11.6), and points Grafana at a
  provisioning tree that holds the core dashboards plus this one.

## Safety

`demo-control` holds the Docker socket, which is root on the Docker host. So:

- Its port is published on **127.0.0.1 only**, whatever `BIND_ADDR` says.
- It has a **fixed allowlist** of six actions. It uses the socket for exactly three
  calls on two fixed containers: kill and start `pulse-flink-taskmanager`, and `cat`
  of the alias map inside `pulse-validator`.
- A POST needs the **`X-Grafana-Action: 1`** header, which Grafana's actions send.
  A custom header makes the browser send a CORS preflight first. Only the Grafana
  origins get a yes, so a web page on another site cannot press the buttons.
  `curl` from the host works with the header: `make demo-run` uses it.
- The override is **never part of the default stack**.

## When something goes wrong

- **"An error has occurred" after a press.** Grafana 11.6 shows only this for any
  refusal. The reason is in the Demo log, or in `curl -s localhost:9110/status`.
- **A button does nothing.** Check `docker logs pulse-demo-control` and that the page
  is on `localhost:3000` or `127.0.0.1:3000`. Another host or port is not an allowed
  origin: set `ALLOWED_ORIGINS` in the override.
- **Stuck in a failure.** Press **Reset**. From a terminal:
  `curl -X POST -H 'X-Grafana-Action: 1' localhost:9110/reset`.
- **The buttons cannot be used at all.** `make f1 RUNS=1` and `make f2 RUNS=1` run
  the same failures from the terminal, and the diagram shows them all the same.

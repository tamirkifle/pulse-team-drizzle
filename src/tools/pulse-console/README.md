# Pulse Console

**Test and operator harness. Not the delivered serving layer.**

It reads the emulator's TCP port directly, bypassing Kafka, the validator and
Flink. The delivered live view is Grafana reading TimescaleDB. This exists to
drive failures and verify detection logic against the control record.

```bash
make tools                                # then http://localhost:8080
# or, without Docker, against an already-running emulator:
python3 console.py
```

There is no `start.sh` here any more. `make up` / `make down` is the one way to
run the stack; a tool that also starts its own emulator is how you end up
measuring the wrong process.

A web UI with buttons for every emulator function, a live stream with the full
raw payload on click, per-device health, the L1-L7 detection counters, and the
control record side by side for comparison.

No CDN, no web fonts, stdlib only: it works with wifi off.

## Do not run it during a measured run

It is a **second direct reader** of port 9000. Measured cost: -1 % at 200 ev/s,
-40 % near the emulator's ceiling. Use it to set up, inject and verify, then stop
it before the clock starts. That is why it sits behind the `tools` profile and
never starts with `docker compose up`.

See `docs/Pulse-Console-UI-Map.pdf` for what every part of the UI means.

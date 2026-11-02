"""
Prometheus helpers shared by the pulse-py services (ING-07).

Contract: docs/contracts/metrics.md. Every service serves GET /metrics on port
8000 inside its container.

Each service builds its own CollectorRegistry instead of using the default one.
The validator imports connector.py for its byte scan, and the unit tests load
connector.py once per test file: with the default registry the second load
raises "Duplicated timeseries", and the validator would serve the connector's
series (a pulse_connector_connected 0 from the wrong job).
"""
import os
from datetime import datetime, timezone

from prometheus_client import (CollectorRegistry, Histogram, disable_created_metrics,
                               start_http_server)

METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))

# prometheus_client adds a <name>_created series to every counter and histogram.
# The contract names exactly what each service serves, so turn them off.
disable_created_metrics()

# metrics.md#histogram-buckets. 30 s and 60 s keep a backlog readable: a quantile
# cannot read higher than the highest finite bucket.
DELAY_BUCKETS = (0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60)


def registry():
    return CollectorRegistry(auto_describe=True)


def delay_histogram(reg, stage):
    """pulse_stage_delay_seconds with only this process's stage label created."""
    h = Histogram("pulse_stage_delay_seconds", "Per-stage delay before storage",
                  ["stage"], buckets=DELAY_BUCKETS, registry=reg)
    return h.labels(stage=stage)


def epoch_of(ts):
    """Unix time of a contract timestamp (2026-10-13T00:57:06.363Z, bytes or str),
    or None if it is not one. fromisoformat only takes the Z suffix from 3.11 on,
    so it is cut and UTC set by hand."""
    if isinstance(ts, bytes):
        ts = ts.decode("ascii", "replace")
    if not isinstance(ts, str) or not ts.endswith("Z"):
        return None
    try:
        return datetime.fromisoformat(ts[:-1]).replace(tzinfo=timezone.utc).timestamp()
    except ValueError:
        return None


def observe_delay(hist, later, earlier_ts):
    """Observe later - earlier_ts. Unreadable ts: nothing observed. A negative delay
    (a clock or source ts ahead of ours) is clamped to 0: a negative observation
    lowers _sum, which rate() reads as a counter reset."""
    earlier = epoch_of(earlier_ts)
    if earlier is None:
        return False
    hist.observe(max(0.0, later - earlier))
    return True


def serve(reg, port=None):
    """Start /metrics on a daemon thread. A bind failure raises, and the restart
    policy retries."""
    start_http_server(METRICS_PORT if port is None else port, registry=reg)

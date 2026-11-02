"""
The /status watchdog (ING-03). Contract: docs/contracts/ingest-ledger.md.

The emulator evicts a reader whose queue fills: it drops the reader from
`connected_clients` but keeps the socket open and still sends what it had
queued, then nothing, ever. Only /status shows it. The watchdog polls it once a
second; the read loop decides, because only it knows when we went quiet.

Pure: poll() takes one /status answer (or None) and returns the ledger records
to write. The connector runs it on its own thread and never lets it touch the
socket. Fields the read loop reads are each written by one thread only.
"""
UNREACHABLE_AFTER = 3       # failed polls in a row before source_unreachable


class Watchdog:
    def __init__(self):
        self.state = None               # "running" | "stopped" | "unreachable" | None
        self._fails = 0
        # written here, read by the read loop
        self.drop = None                # (conn_id, seen_at, clients, clients_when_connected, emitted)
        self.emitted = None             # events_emitted at the latest good poll
        # written by the read loop, read here
        self.conn_id = None             # the connection that has delivered a line
        self._conn_seen = None          # which conn_id clients_when_connected belongs to
        self.clients_when_connected = None

    def connection_open(self, conn_id):
        """Called by the read loop on a connection's first line."""
        self.conn_id = conn_id

    def connection_closed(self):
        self.conn_id = None

    def poll(self, status, now):
        """One /status answer (None = no answer) -> ledger records [(event, fields)]."""
        out = []
        if status is None:
            self._fails += 1
            if self._fails >= UNREACHABLE_AFTER and self.state != "unreachable":
                self.state = "unreachable"
                out.append(("source_unreachable", {}))
            return out
        self._fails = 0
        running = status.get("running")
        new = "stopped" if running is False else "running"
        if new != self.state:
            if new == "stopped":
                out.append(("source_stopped", {}))
            elif self.state in ("stopped", "unreachable"):
                out.append(("source_running", {}))
            self.state = new

        emitted = status.get("events_emitted")
        if isinstance(emitted, int):
            self.emitted = emitted

        clients = status.get("connected_clients")
        conn = self.conn_id
        if conn is None or not isinstance(clients, int):
            self.drop = None
            return out
        if self._conn_seen != conn:     # first poll after this connection's first line
            self._conn_seen, self.clients_when_connected = conn, clients
            self.drop = None
            return out
        if clients < self.clients_when_connected:
            if self.drop is None or self.drop[0] != conn:
                self.drop = (conn, now, clients, self.clients_when_connected, emitted)
        else:
            self.drop = None            # back up: another client came and went
        return out

    def evicted(self, conn_id, quiet_s, quiet_needed):
        """The read loop asks, on a recv timeout: were we evicted? Yes when our
        connection's client count fell, we have been quiet long enough, and the
        source kept emitting since (so the quiet is not the source's)."""
        d = self.drop
        if d is None or d[0] != conn_id or quiet_s < quiet_needed:
            return None
        if d[4] is None or self.emitted is None or self.emitted <= d[4]:
            return None
        return d

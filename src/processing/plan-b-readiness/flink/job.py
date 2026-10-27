"""PRC-09: ADR-0002 late and gap rules in PyFlink.

    python job.py <input.jsonl> <output dir>

Runs on a local mini-cluster: a non-parallel source in arrival order, then a
`KeyedProcessFunction` per (source_id, run_id, device_id) at parallelism 2 that calls
adr0002.on_event. An event-time timer at the next gap deadline confirms the gaps of a
key that goes silent; at the end of the bounded input Flink's final watermark fires
them. Writes JSON lines to <output dir>/part-0.jsonl; check.py compares them.
"""
import json, os, pickle, sys

from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import KeyedProcessFunction, StreamExecutionEnvironment
from pyflink.datastream.state import ValueStateDescriptor

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import adr0002  # noqa: E402


class EventTime(TimestampAssigner):
    """Event time for Flink's watermark: the event's `ts`."""

    def extract_timestamp(self, value, record_timestamp):
        """`ts` of one JSON line, in epoch ms."""
        return adr0002.ts_ms(json.loads(value)["ts"])


class Adr0002(KeyedProcessFunction):
    """The ADR-0002 rule per key. Flink keys the state, so each call sees one key's dict."""

    def open(self, ctx):
        """Declare the keyed state: the adr0002 state dict, pickled."""
        self.state = ctx.get_state(ValueStateDescriptor("adr0002", Types.PICKLED_BYTE_ARRAY()))

    def _load(self):
        """The current key's state, or a new one for a key not seen yet."""
        raw = self.state.value()
        return pickle.loads(raw) if raw is not None else adr0002.new_state()

    def _save(self, st, ctx):
        """Store the state, and set a timer at the next pending gap's deadline.

        Flink keeps one timer per key and timestamp, so registering the same deadline
        again after each event is harmless.
        """
        self.state.update(pickle.dumps(st))
        deadline = adr0002.next_deadline(st)
        if deadline is not None:
            ctx.timer_service().register_event_time_timer(deadline)

    def process_element(self, value, ctx):
        """One event, in arrival order: apply the rule and emit its records as JSON lines."""
        e = json.loads(value)
        key = tuple(ctx.get_current_key().split("|"))
        st = self._load()
        out = adr0002.on_event(st, key, e)
        self._save(st, ctx)
        for r in out:
            yield json.dumps(r)

    def on_timer(self, timestamp, ctx):
        """Flink's watermark reached a gap deadline: confirm the gaps it has passed.

        This covers a key that went silent after a gap, so its own watermark stopped.
        """
        key = tuple(ctx.get_current_key().split("|"))
        st = self._load()
        out = adr0002.advance(st, key, ctx.timer_service().current_watermark())
        self._save(st, ctx)
        for r in out:
            yield json.dumps(r)


def main(src, out_dir):
    """Run the rule over src (JSON lines, arrival order) and write the records to out_dir."""
    env =StreamExecutionEnvironment.get_execution_environment()
    # A Python key selector is its own operator, at the default parallelism. Above the
    # source's parallelism it gets the events round-robin, and per-key order is lost
    # before key_by. So the default stays at the source's 1 and only the keyed step is 2.
    env.set_parallelism(1)
    lines = [l for l in open(src).read().splitlines() if l.strip()]

    watermarks = (WatermarkStrategy
                  .for_bounded_out_of_orderness(Duration.of_millis(adr0002.LATENESS_MS))
                  .with_timestamp_assigner(EventTime()))
    events = (env.from_collection(lines, type_info=Types.STRING())
              .assign_timestamps_and_watermarks(watermarks))

    def key(value):
        """The ADR-0002 key as one string, so Flink can hash it: source_id|run_id|device_id."""
        e = json.loads(value)
        return f"{e['source_id']}|{e['run_id']}|{e['device_id']}"

    out = (events.key_by(key, key_type=Types.STRING())
           .process(Adr0002(), output_type=Types.STRING()).set_parallelism(2))

    os.makedirs(out_dir, exist_ok=True)
    n = 0
    with open(os.path.join(out_dir, "part-0.jsonl"), "w") as f, out.execute_and_collect("prc09-flink") as rows:
        for r in rows:
            f.write(r + "\n")
            n += 1
    print(f"{n} records -> {out_dir}")


if __name__ == "__main__":
    main(*sys.argv[1:3])

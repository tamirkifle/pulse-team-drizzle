"""PRC-09: ADR-0002 late and gap rules in Spark Structured Streaming.

    spark-submit job.py <input dir> <output dir> [--timeout none|event]

Reads the input folder one file per micro-batch, so the per-key state must carry over
between batches. Per (source_id, run_id, device_id), `applyInPandasWithState` runs
adr0002.on_event over the batch's rows. Writes JSON lines; check.py compares them.

`--timeout none` (default): no Spark watermark. Gaps are confirmed by the per-key
watermark in adr0002, so a key that goes silent keeps its pending gap until it sends again.

`--timeout event`: also sets a Spark watermark (10 s) and an event-time timeout at the
next gap deadline, so a silent key's gap is still confirmed. This is the variant to check
for dropped late rows: Spark filters input rows below its watermark before a stateful
operator that uses event-time timeouts.
"""
import argparse, json, os, sys

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import adr0002  # noqa: E402

INPUT = "source_id STRING, run_id STRING, device_id STRING, seq LONG, ts STRING, line_no LONG"
OUTPUT = ("kind STRING, source_id STRING, run_id STRING, device_id STRING, seq LONG, ts STRING, "
          "line_no LONG, is_late BOOLEAN, is_duplicate BOOLEAN, watermark STRING, "
          "first_missing_seq LONG, last_missing_seq LONG, confirmed_at_watermark STRING")
STATE = "json STRING"
COLUMNS = [c.split()[0] for c in OUTPUT.split(", ")]
DTYPES = {"seq": "Int64", "line_no": "Int64", "first_missing_seq": "Int64", "last_missing_seq": "Int64",
          "is_late": "boolean", "is_duplicate": "boolean"}


def frame(rows):
    """adr0002 records to a pandas frame in the OUTPUT schema.

    Nullable dtypes, so a column that is empty for some kinds (seq for a gap) still
    converts to Spark LONG / BOOLEAN through Arrow.
    """
    return pd.DataFrame(rows, columns=COLUMNS).astype(DTYPES)


def make_step(use_timeout):
    """The function applyInPandasWithState calls, with or without an event-time timeout."""
    def step(key, pdfs, state):
        """One call per key per micro-batch, or per key when its timeout fires.

        Loads the key's adr0002 state from Spark's state (a JSON string), applies the
        batch's rows in arrival order, or confirms gaps on a timeout, saves the state and
        yields the records as one frame.
        """
        key = tuple(key)
        st = json.loads(state.get[0]) if state.exists else adr0002.new_state()
        if state.hasTimedOut:
            out = adr0002.advance(st, key, state.getCurrentWatermarkMs())
        else:
            # Rows of one key arrive in one group per batch, but not in arrival order:
            # the shuffle loses it. line_no is the arrival order (valid-events contract).
            batch = pd.concat(list(pdfs)).sort_values("line_no")
            out = []
            for e in batch.to_dict("records"):
                e["seq"], e["line_no"] = int(e["seq"]), int(e["line_no"])
                out += adr0002.on_event(st, key, e)
        state.update((json.dumps(st),))
        deadline = adr0002.next_deadline(st)
        if use_timeout and deadline is not None:
            # Must be past the current watermark, or Spark rejects it.
            state.setTimeoutTimestamp(max(deadline, state.getCurrentWatermarkMs() + 1))
        yield frame(out)
    return step


def main():
    """Read the input folder as a stream, apply the rule per key, write JSON lines, then stop.

    availableNow processes every file present at start (one per micro-batch) and ends.
    """
    p = argparse.ArgumentParser()
    p.add_argument("input")
    p.add_argument("output")
    p.add_argument("--timeout", choices=["none", "event"], default="none")
    a = p.parse_args()

    spark = (SparkSession.builder.appName(f"prc09-spark-{a.timeout}")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    events = spark.readStream.schema(INPUT).option("maxFilesPerTrigger", 1).json(a.input)
    timeout = GroupStateTimeout.NoTimeout
    if a.timeout == "event":
        events = (events.withColumn("event_time", F.to_timestamp("ts"))
                  .withWatermark("event_time", f"{adr0002.LATENESS_MS // 1000} seconds"))
        timeout = GroupStateTimeout.EventTimeTimeout

    out = (events.groupBy("source_id", "run_id", "device_id")
           .applyInPandasWithState(make_step(a.timeout == "event"), OUTPUT, STATE, "append", timeout))

    q = (out.writeStream.format("json").option("path", a.output)
         .option("checkpointLocation", a.output + "-checkpoint")
         .trigger(availableNow=True).start())
    q.awaitTermination()
    print(f"batches: {len(q.recentProgress)}")


if __name__ == "__main__":
    main()

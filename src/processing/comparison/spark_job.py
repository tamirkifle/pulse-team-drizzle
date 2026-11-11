"""REL-05 / PRC-06 comparison slice on Spark: valid-events -> TimescaleDB, as Flink does.

The slice agreed in L-comparison is the 1-minute average heart rate per device. In the
pipeline, Flink (job/thin_slice.py) stores each event in `telemetry` and TimescaleDB's
`telemetry_1m` computes the minute. Spark does the same here, so both engines split
the work the same way (proposal on #20):

  - each event is upserted into `telemetry_spark` (comparison/spark_tables.sql), with
    the same key and the same ON CONFLICT ... DO UPDATE as Flink's telemetry upsert
    (job/db_rows.py), so a duplicate or a re-delivered event lands on the same row
  - `telemetry_spark_1m`, defined like `telemetry_1m`, computes the minute. A late
    event is stored like any other and lands in its minute on the next refresh

So Spark needs no windows, no watermark and no state that grows: nothing is dropped,
however late (ADR-0002, L-comparison-late). Like Flink, it sets no quality flags and
writes no `quality_events` or `device_state`, so it stays a slice.

Delay is `stored_at - validated_at` on both sides, as in the store stage of the
metrics contract.

A value that does not parse is printed to the log as UNPARSED and not stored; the job
keeps running, as Flink's ParseOrReport does. valid-events should never carry one.

Runs in the `spark` service (`make comparison`). Settings come from the environment:
  KAFKA_BOOTSTRAP           kafka:9092
  IN_TOPIC                  valid-events
  STARTING_OFFSETS          earliest  (both engines read the same offsets, test plan)
  MAX_OFFSETS_PER_TRIGGER   10000 from compose (events per micro-batch; unset: no cap)
  CHECKPOINT_DIR            /tmp/ckpt-comparison
  DB_HOST / DB_PORT / DB_NAME / DB_USER / POSTGRES_PASSWORD   timescaledb / 5432 / pulse / pulse / pulse
"""
import os
import re
import sys

import psycopg
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

HERE = os.path.dirname(os.path.abspath(__file__))
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
IN_TOPIC = os.environ.get("IN_TOPIC", "valid-events")
STARTING_OFFSETS = os.environ.get("STARTING_OFFSETS", "earliest")
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER")
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/tmp/ckpt-comparison")
DSN = "host={} port={} dbname={} user={} password={}".format(
    os.environ.get("DB_HOST", "timescaledb"), os.environ.get("DB_PORT", "5432"),
    os.environ.get("DB_NAME", "pulse"), os.environ.get("DB_USER", "pulse"),
    os.environ.get("POSTGRES_PASSWORD", "pulse"))

COLUMNS = ["source_id", "run_id", "device_id", "seq", "ts",
           "heart_rate_bpm", "spo2_pct", "steps_cumulative", "skin_temp_c", "battery_pct", "activity",
           "origin", "ingested_at", "validated_at"]
# The fields the table stores; from_json ignores the rest of the contract's Value.
VALUE = ("source_id STRING, run_id STRING, device_id STRING, seq INT, ts STRING, "
         "heart_rate_bpm DOUBLE, spo2_pct DOUBLE, steps_cumulative INT, skin_temp_c DOUBLE, "
         "battery_pct DOUBLE, activity STRING, origin STRING, ingested_at STRING, validated_at STRING")

# Flink's telemetry upsert (job/db_rows.py TELEMETRY_SQL) without is_late.
UPSERT = """
INSERT INTO telemetry_spark (source_id, run_id, device_id, seq, ts,
    heart_rate_bpm, spo2_pct, steps_cumulative, skin_temp_c, battery_pct, activity,
    origin, ingested_at, validated_at)
VALUES (%s, %s, %s, %s, CAST(%s AS timestamptz),
    %s, %s, %s, %s, %s, %s,
    %s, CAST(%s AS timestamptz), CAST(%s AS timestamptz))
ON CONFLICT (source_id, run_id, device_id, seq, ts) DO UPDATE SET
    heart_rate_bpm = EXCLUDED.heart_rate_bpm,
    spo2_pct = EXCLUDED.spo2_pct,
    steps_cumulative = EXCLUDED.steps_cumulative,
    skin_temp_c = EXCLUDED.skin_temp_c,
    battery_pct = EXCLUDED.battery_pct,
    activity = EXCLUDED.activity,
    origin = EXCLUDED.origin,
    ingested_at = EXCLUDED.ingested_at,
    validated_at = EXCLUDED.validated_at
"""


def create_tables():
    """Run spark_tables.sql one statement at a time.

    A continuous aggregate cannot be created inside a transaction, so the file is not
    sent as one multi-statement query.
    """
    with open(os.path.join(HERE, "spark_tables.sql")) as f:
        sql = re.sub(r"--[^\n]*", "", f.read())
    with psycopg.connect(DSN, autocommit=True) as conn:
        for statement in (s.strip() for s in sql.split(";")):
            if statement:
                conn.execute(statement)


_conn = None  # one connection per Python worker, reused across batches


def write_partition(rows):
    """Upsert one partition of a micro-batch; report a value that did not parse."""
    global _conn
    good = []
    for r in rows:
        if r.e is None or any(r.e[c] is None for c in COLUMNS):
            print(f"UNPARSED: {(r.raw or '')[:200]}", file=sys.stderr, flush=True)
        else:
            good.append(tuple(r.e[c] for c in COLUMNS))
    if not good:
        return
    if _conn is None or _conn.closed:
        _conn = psycopg.connect(DSN)
    with _conn.cursor() as cur:
        cur.executemany(UPSERT, good)
    _conn.commit()


def write_batch(batch, _batch_id):
    batch.foreachPartition(write_partition)


create_tables()

spark = (SparkSession.builder.appName("pulse-comparison-1m")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

events = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", BOOTSTRAP)
          .option("subscribe", IN_TOPIC)
          .option("startingOffsets", STARTING_OFFSETS)
          .options(**({"maxOffsetsPerTrigger": MAX_OFFSETS} if MAX_OFFSETS else {}))
          .load()
          .select(col("value").cast("string").alias("raw"))
          .select("raw", from_json(col("raw"), VALUE).alias("e")))

# No trigger interval: the next micro-batch starts as soon as the last one is stored,
# the closest Spark gets to Flink's 200 ms flush. The batch is committed to the
# checkpoint only after foreachBatch returns, so a restart re-delivers it, and the
# upsert absorbs that (at-least-once, as Flink).
(events.writeStream
    .foreachBatch(write_batch)
    .option("checkpointLocation", CHECKPOINT_DIR)
    .start()
    .awaitTermination())

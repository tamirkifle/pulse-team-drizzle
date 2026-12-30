"""PRC-06: the comparison slice on Flink with only the slice's work, as Spark does it.

    Started and cancelled by comparison/bench.sh (ENGINES=flink-slice); not part of
    the pipeline, and never run with the pipeline job (it would take its slot).

Graph:
    Kafka valid-events -> parse -> JDBC upsert into telemetry_flink

It is thin_slice.py without the quality rule (no keyed state, no is_late) and
without the device_state and quality_events writes, so it does what spark_slice.py
does. Everything else is the pipeline's: parallelism 1, one Python step per event,
the same parser and row mapping, the same JDBC sink and flush settings (`FLUSH_MS`, 50 ms
by default, or 1,000 rows), the same checkpoints. telemetry_flink has telemetry_spark's shape
(comparison/spark_tables.sql with the name changed; bench.sh creates and drops it).

START_OFFSETS: "committed" (default: where this job's group last committed, else the
latest offset, so a cancelled slice resumes and misses nothing, as Spark resumes from
its checkpoint) or Spark's startingOffsets JSON for valid-events, for example
{"valid-events":{"0":12,"1":40,"2":7}}, so both read the same backlog.
"""
import json
import os
import sys

from pyflink.common import Configuration, Row, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import CheckpointingMode, StreamExecutionEnvironment
from pyflink.datastream.connectors.jdbc import JdbcConnectionOptions, JdbcExecutionOptions
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy, KafkaOffsetsInitializer, KafkaSource, KafkaTopicPartition)
from pyflink.datastream.functions import FlatMapFunction

HERE = os.path.dirname(os.path.abspath(__file__))
JOB = os.path.join(HERE, "..", "job")
sys.path.insert(0, JOB)

from db_rows import telemetry_row          # noqa: E402  (after the path)
from thin_slice import (                    # noqa: E402
    BATCH_ROWS, CHECKPOINT_MS, DB_PASSWORD, DB_USER, FLUSH_MS, JDBC_URL, KAFKA_BOOTSTRAP,
    KAFKA_TOPIC, PY_BUNDLE_MS, jdbc_sink)
from valid_event import parse               # noqa: E402

JOB_NAME = "prc-06-flink-slice"
START_OFFSETS = os.environ.get("START_OFFSETS", "committed")

# Spark's UPSERT (spark_slice.py), with JDBC placeholders and the table name changed.
UPSERT = """
INSERT INTO telemetry_flink (source_id, run_id, device_id, seq, ts,
    heart_rate_bpm, spo2_pct, steps_cumulative, skin_temp_c, battery_pct, activity,
    origin, ingested_at, validated_at)
VALUES (?, ?, ?, ?, CAST(? AS timestamptz),
    ?, ?, ?, ?, ?, ?,
    ?, CAST(? AS timestamptz), CAST(? AS timestamptz))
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
COLUMNS = ["source_id", "run_id", "device_id", "seq", "ts",
           "heart_rate_bpm", "spo2_pct", "steps_cumulative", "skin_temp_c", "battery_pct",
           "activity", "origin", "ingested_at", "validated_at"]
ROW_TYPE = Types.ROW_NAMED(COLUMNS, [
    Types.STRING(), Types.STRING(), Types.STRING(), Types.INT(), Types.STRING(),
    Types.DOUBLE(), Types.DOUBLE(), Types.INT(), Types.DOUBLE(), Types.DOUBLE(), Types.STRING(),
    Types.STRING(), Types.STRING(), Types.STRING()])
IS_LATE = 11   # telemetry_row's is_late position; the slice has no such column


class ParseToRow(FlatMapFunction):
    """Parse each Kafka value into a telemetry_flink row; report a bad one (UNPARSED)."""

    def flat_map(self, value):
        try:
            values = telemetry_row(parse(value), False)
        except ValueError as e:
            print(f"UNPARSED ({e}): {value[:200]}", file=sys.stderr, flush=True)
            return
        yield Row(*(values[:IS_LATE] + values[IS_LATE + 1:]))


def starting_offsets():
    if START_OFFSETS == "committed":
        return KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.LATEST)
    parts = json.loads(START_OFFSETS)[KAFKA_TOPIC]
    return KafkaOffsetsInitializer.offsets(
        {KafkaTopicPartition(KAFKA_TOPIC, int(p)): int(o) for p, o in parts.items()})


def main():
    config = Configuration()
    config.set_string("python.fn-execution.bundle.time", str(PY_BUNDLE_MS))
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)                                   # as the pipeline job
    for f in ("valid_event.py", "db_rows.py"):
        env.add_python_file(os.path.join(JOB, f))
    env.enable_checkpointing(CHECKPOINT_MS, CheckpointingMode.AT_LEAST_ONCE)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(JOB_NAME)          # its own group: the pipeline's offsets stay as they are
        .set_starting_offsets(starting_offsets())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    connection = (
        JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
        .with_url(JDBC_URL)
        .with_driver_name("org.postgresql.Driver")
        .with_user_name(DB_USER)
        .with_password(DB_PASSWORD)
        .build())
    execution = (
        JdbcExecutionOptions.builder()
        .with_batch_interval_ms(FLUSH_MS)
        .with_batch_size(BATCH_ROWS)
        .with_max_retries(3)
        .build())

    (env.from_source(source, WatermarkStrategy.no_watermarks(), "valid-events")
     .flat_map(ParseToRow(), output_type=ROW_TYPE)
     .add_sink(jdbc_sink(UPSERT, ROW_TYPE, connection, execution))
     .name("telemetry_flink"))

    env.execute(JOB_NAME)


if __name__ == "__main__":
    main()

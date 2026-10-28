"""PRC-02 thin slice: valid-events -> lateness -> telemetry and device_state in TimescaleDB.

    make flink-run JOB=job/thin_slice.py

Graph:
    Kafka valid-events -> parse -> key by (source_id, run_id, device_id)
      -> set is_late (max ts of the key - 10 s) -> JDBC upsert into telemetry
                                                -> JDBC upsert into device_state (out-of-order guard)

Both JDBC sinks flush every 200 ms, on each checkpoint, or at 1,000 rows, whichever
comes first (ADR-0003). Delivery is at-least-once; the upserts make a re-delivered
event land on the same row (ADR-0002), so a restart stores no duplicate rows.

A value that does not parse is printed to the TaskManager log as UNPARSED with the
reason and counted in the `unparsed` metric. It is never dropped silently, and the
job keeps running.
"""
import os
import sys

from pyflink.common import Configuration, Row, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import CheckpointingMode, StreamExecutionEnvironment
from pyflink.datastream.connectors.jdbc import (
    JdbcConnectionOptions, JdbcExecutionOptions, JdbcSink)
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy, KafkaOffsetsInitializer, KafkaSource)
from pyflink.datastream.functions import FlatMapFunction, KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.java_gateway import get_gateway
from pyflink.util.java_utils import to_jarray

from db_rows import (
    DEVICE_STATE_COLUMNS, DEVICE_STATE_SQL, TELEMETRY_COLUMNS, TELEMETRY_SQL,
    device_state_row, event_time_ms, is_late, telemetry_row)
from valid_event import parse

HERE = os.path.dirname(os.path.abspath(__file__))
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "valid-events")
GROUP_ID = os.environ.get("GROUP_ID", "prc-02-thin-slice")
CHECKPOINT_MS = int(os.environ.get("CHECKPOINT_MS", "10000"))
JDBC_URL = os.environ.get("JDBC_URL", "jdbc:postgresql://timescaledb:5432/pulse")
DB_USER = os.environ.get("DB_USER", "pulse")
DB_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "pulse")
FLUSH_MS = int(os.environ.get("FLUSH_MS", "200"))      # PRC-02: flush on time, <= 200 ms
BATCH_ROWS = int(os.environ.get("BATCH_ROWS", "1000"))
# PyFlink hands events to Python in bundles, by default up to 1 s each. With two
# Python steps that adds up to ~2 s before the sink. 50 ms keeps it small.
PY_BUNDLE_MS = int(os.environ.get("PY_BUNDLE_MS", "50"))

TELEMETRY_TYPE = Types.ROW_NAMED(TELEMETRY_COLUMNS, [
    Types.STRING(), Types.STRING(), Types.STRING(), Types.INT(), Types.STRING(),
    Types.DOUBLE(), Types.DOUBLE(), Types.INT(), Types.DOUBLE(), Types.DOUBLE(), Types.STRING(),
    Types.BOOLEAN(), Types.STRING(), Types.STRING(), Types.STRING()])
DEVICE_STATE_TYPE = Types.ROW_NAMED(DEVICE_STATE_COLUMNS, [
    Types.STRING(), Types.STRING(), Types.STRING(), Types.INT(), Types.STRING(),
    Types.DOUBLE(), Types.DOUBLE(), Types.INT(), Types.DOUBLE(), Types.DOUBLE(), Types.STRING()])


class ParseOrReport(FlatMapFunction):
    """Parse each Kafka value; report a bad one instead of failing or hiding it."""

    def open(self, runtime_context):
        self.unparsed = runtime_context.get_metrics_group().counter("unparsed")

    def flat_map(self, value):
        try:
            yield parse(value)
        except ValueError as e:  # json.JSONDecodeError is a ValueError
            self.unparsed.inc()
            print(f"UNPARSED ({e}): {value[:200]}", file=sys.stderr, flush=True)


class FlagLate(KeyedProcessFunction):
    """Pair each event with is_late, decided once, at first arrival (ADR-0002).

    The watermark is per key: this key's max ts before this event, minus 10 s.
    """

    def open(self, runtime_context):
        self.max_ts = runtime_context.get_state(ValueStateDescriptor("max_ts", Types.LONG()))

    def process_element(self, value, ctx):
        ts = event_time_ms(value.ts)
        max_ts = self.max_ts.value()
        yield value, is_late(ts, max_ts)
        if max_ts is None or ts > max_ts:
            self.max_ts.update(ts)


def jdbc_sink(sql, row_type, connection, execution):
    """A JDBC sink for Rows of `row_type`. Same as PyFlink's JdbcSink.sink(), with one fix.

    PyFlink 1.20 looks up createRowJdbcStatementBuilder on JdbcOutputFormat, which
    flink-connector-jdbc 3.3.0 no longer has; it is on RowJdbcOutputFormat. Calling
    JdbcSink.sink() directly fails at submit with NoSuchMethodException.
    """
    gateway = get_gateway()
    type_util = gateway.jvm.org.apache.flink.connector.jdbc.utils.JdbcTypeUtil
    sql_types = to_jarray(gateway.jvm.int, [
        type_util.typeInformationToSqlType(t.get_java_type_info())
        for t in row_type.get_field_types()])
    output_format = gateway.jvm.Class.forName(
        "org.apache.flink.connector.jdbc.internal.RowJdbcOutputFormat", False,
        gateway.jvm.Thread.currentThread().getContextClassLoader())
    method = output_format.getDeclaredMethod(
        "createRowJdbcStatementBuilder",
        to_jarray(gateway.jvm.Class, [to_jarray(gateway.jvm.int, []).getClass()]))
    method.setAccessible(True)
    statement_builder = method.invoke(None, to_jarray(gateway.jvm.Object, [sql_types]))
    return JdbcSink(gateway.jvm.org.apache.flink.connector.jdbc.JdbcSink.sink(
        sql, statement_builder,
        execution._j_jdbc_execution_options, connection._j_jdbc_connection_options))


def main():
    """Build the job graph and submit it; it runs until cancelled."""
    config = Configuration()
    config.set_string("python.fn-execution.bundle.time", str(PY_BUNDLE_MS))
    env = StreamExecutionEnvironment.get_execution_environment(config)
    # ADR-0002 needs per-device order. A Python key selector runs at the default
    # parallelism; above the source's 1 it gets events round-robin and loses that
    # order (see plan-b-readiness/flink/job.py). So the whole job stays at 1.
    env.set_parallelism(1)
    # The TaskManager has no src/processing mount, so ship the helpers with the job.
    env.add_python_file(os.path.join(HERE, "valid_event.py"))
    env.add_python_file(os.path.join(HERE, "db_rows.py"))

    # At-least-once is enough: the upserts absorb re-delivered events (ADR-0002).
    # The JDBC sinks also flush on each checkpoint, before offsets are committed.
    env.enable_checkpointing(CHECKPOINT_MS, CheckpointingMode.AT_LEAST_ONCE)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(GROUP_ID)
        .set_starting_offsets(
            KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST))
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    flagged = (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "valid-events")
        .flat_map(ParseOrReport())
        .key_by(lambda e: f"{e.source_id}|{e.run_id}|{e.device_id}", key_type=Types.STRING())
        .process(FlagLate())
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

    (flagged
     .map(lambda p: Row(*telemetry_row(p[0], p[1])), output_type=TELEMETRY_TYPE)
     .add_sink(jdbc_sink(TELEMETRY_SQL, TELEMETRY_TYPE, connection, execution))
     .name("telemetry"))
    (flagged
     .map(lambda p: Row(*device_state_row(p[0])), output_type=DEVICE_STATE_TYPE)
     .add_sink(jdbc_sink(DEVICE_STATE_SQL, DEVICE_STATE_TYPE, connection, execution))
     .name("device_state"))

    env.execute("prc-02-thin-slice")


if __name__ == "__main__":
    main()

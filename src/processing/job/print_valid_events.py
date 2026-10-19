"""PRC-01 Flink spike: read valid-events, parse each value, print it.

Output goes to the TaskManager's stdout, not to the terminal that submitted the job:
    docker compose logs -f flink-taskmanager

A value that does not parse is printed as UNPARSED with the reason, and the job keeps
running. The validator should make that impossible, so seeing one means drift.
"""
import os

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import CheckpointingMode, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy, KafkaOffsetsInitializer, KafkaSource)

from valid_event import parse

HERE = os.path.dirname(os.path.abspath(__file__))
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "valid-events")
GROUP_ID = os.environ.get("GROUP_ID", "prc-01-print")
CHECKPOINT_MS = int(os.environ.get("CHECKPOINT_MS", "10000"))


def to_line(value):
    """Turn one Kafka value into the line the job prints.

    Runs in the TaskManager's Python worker, once per event. A value that parses
    becomes "PARSED ValidEvent(...)"; one that does not becomes "UNPARSED (reason): "
    plus its first 200 characters, so a bad value is visible and never stops the job.
    """
    try:
        return f"PARSED {parse(value)!r}"
    except ValueError as e:  # json.JSONDecodeError is a ValueError
        return f"UNPARSED ({e}): {value[:200]}"


def main():
    """Build the job graph (Kafka source -> to_line -> print) and submit it.

    The lines before env.execute() only describe the graph; execute() sends it to
    the JobManager, which runs it on the TaskManager until the job is cancelled.
    """
    env = StreamExecutionEnvironment.get_execution_environment()
    # The TaskManager has no src/processing mount, so ship the parser with the
    # job. Then `make flink-run JOB=job/print_valid_events.py` needs no -pyfs.
    env.add_python_file(os.path.join(HERE, "valid_event.py"))

    # On from the start, as the pipeline runs it (F2). At-least-once is enough:
    # duplicates are dropped downstream by identity (ADR-0002). Restoring from
    # a checkpoint after a TaskManager kill is PRC-04.
    env.enable_checkpointing(CHECKPOINT_MS, CheckpointingMode.AT_LEAST_ONCE)

    # The source commits its offsets to the group on each checkpoint. A fresh
    # submit resumes from them; with none yet, it starts at the earliest offset,
    # so events produced before the first submit are printed too.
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

    # No watermarks yet: printing needs no event time. PRC-03 adds the 10 s one.
    # print() writes to the TaskManager's stdout; PRC-02 replaces it with the DB sink.
    (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "valid-events")
        .map(to_line, output_type=Types.STRING())
        .print()
    )

    env.execute("prc-01-print-valid-events")


if __name__ == "__main__":
    main()

"""T09 Flink spike job: read events from Kafka, count events per device every 10 s.

Lines that are not valid JSON (or have no device_id) are counted under the key
"_unparsed" so they are visible, not silently dropped.
Output goes to the TaskManager log: docker compose logs -f taskmanager
"""
import json
import os

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.window import TumblingProcessingTimeWindows

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "spike-events")


def to_device_count(line):
    try:
        device_id = json.loads(line)["device_id"]
    except (ValueError, KeyError, TypeError):
        device_id = "_unparsed"
    return device_id, 1


def main():
    env = StreamExecutionEnvironment.get_execution_environment()

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(KAFKA_TOPIC)
        .set_group_id("flink-spike")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "kafka-source")
        .map(to_device_count, output_type=Types.TUPLE([Types.STRING(), Types.INT()]))
        .key_by(lambda pair: pair[0])
        .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
        .reduce(lambda a, b: (a[0], a[1] + b[1]))
        .print()
    )

    env.execute("t09-count-per-device")


if __name__ == "__main__":
    main()

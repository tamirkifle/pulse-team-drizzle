"""Throwaway spike forwarder: emulator TCP lines -> Kafka topic.

Not the real connector (that is T06). It copies each line as-is, bad lines too,
so the Flink job can count them instead of losing them.
"""
import os
import socket
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

EMULATOR_HOST = os.environ.get("EMULATOR_HOST", "emulator")
EMULATOR_PORT = int(os.environ.get("EMULATOR_PORT", "9000"))
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "spike-events")


def make_producer():
    while True:
        try:
            return KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
        except NoBrokersAvailable:
            print("Kafka not ready, retrying in 2 s")
            time.sleep(2)


def main():
    producer = make_producer()
    sent = 0
    while True:
        try:
            with socket.create_connection((EMULATOR_HOST, EMULATOR_PORT), timeout=10) as sock:
                sock.settimeout(30)  # no data for 30 s -> reconnect
                print(f"connected to {EMULATOR_HOST}:{EMULATOR_PORT}")
                for line in sock.makefile("rb"):
                    line = line.rstrip(b"\r\n")
                    if not line:
                        continue
                    producer.send(KAFKA_TOPIC, line)
                    sent += 1
                    if sent % 100 == 0:
                        print(f"sent {sent} lines to {KAFKA_TOPIC}")
        except OSError as e:
            print(f"emulator connection problem: {e}; reconnecting in 2 s")
            time.sleep(2)


if __name__ == "__main__":
    main()

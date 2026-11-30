"""Publishes simulated flight events to Kafka."""
import json
import os
import random
import time

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from events import generate_flight_event

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "flights")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "2"))
BAD_RECORD_RATE = float(os.getenv("BAD_RECORD_RATE", "0.03"))


def connect(retries: int = 30, delay: float = 2.0) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                linger_ms=50,
            )
        except NoBrokersAvailable:
            print(f"Kafka not ready ({attempt}/{retries}), retrying in {delay}s...", flush=True)
            time.sleep(delay)
    raise RuntimeError(f"Could not connect to Kafka at {BOOTSTRAP}")


def main() -> None:
    producer = connect()
    print(f"Producing to {BOOTSTRAP} topic '{TOPIC}' at ~{EVENTS_PER_SECOND} events/s", flush=True)
    sent = 0
    try:
        while True:
            event = generate_flight_event(bad_rate=BAD_RECORD_RATE)
            producer.send(TOPIC, value=event)
            sent += 1
            if sent % 50 == 0:
                print(f"sent {sent} events", flush=True)
            time.sleep(random.expovariate(EVENTS_PER_SECOND))
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()

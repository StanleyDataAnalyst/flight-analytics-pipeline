# kafka_producer.py
from kafka import KafkaProducer
import json
import random
import time
from faker import Faker

fake = Faker()
producer = KafkaProducer(bootstrap_servers='kafka:9092',
                         value_serializer=lambda v: json.dumps(v).encode('utf-8'))

def generate_flight_event():
    return {
        "flight_id": f"FL{random.randint(1000, 9999)}",
        "airline": random.choice(["AA", "BA", "LH", "UA", "EK"]),
        "origin": fake.city(),
        "destination": fake.city(),
        "scheduled_departure": int(time.time()),
        "actual_departure": int(time.time()) + random.randint(-30, 60),
        "status": random.choice(["On Time", "Delayed", "Cancelled", "Boarding"]),
        "delay_minutes": random.randint(0, 120),
        "gate": random.choice(["A1", "B2", "C3", "D4"])
    }

while True:
    event = generate_flight_event()
    producer.send('flights', value=event)
    print(f"Produced: {event}")
    time.sleep(random.uniform(0.5, 2))  # 模拟实时数据流
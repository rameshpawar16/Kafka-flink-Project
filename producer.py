from kafka import KafkaProducer
import json
import random
import time

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

topic = "user_events_stream"

while True:
    event = {
        "event_id": random.randint(1000, 9999),
        "user_id": random.randint(1, 50),
        "event_type": random.choice(["click", "purchase", "view"]),
        "timestamp": int(time.time()),
        "feature_1": round(random.random(), 2),
        "feature_2": round(random.random(), 2),
        "feature_3": round(random.random(), 2)
    }

    producer.send(topic, event)
    print("Sent Event:", event)

    time.sleep(2)
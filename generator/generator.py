import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC = os.environ.get("KAFKA_TOPIC", "iot-events")
INTERVAL = float(os.environ.get("EMIT_INTERVAL_SECONDS", "1"))

DEVICE_TYPES = [1, 2, 3, 4, 5, 6]


# ждём пока кафка поднимется
def make_producer():
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
        except Exception:
            print("кафка ещё не готова, ждём...", flush=True)
            time.sleep(3)


producer = make_producer()

while True:
    now = datetime.now(timezone.utc)
    msg = {
        "device_type_id": random.choice(DEVICE_TYPES),
        "ts": int(now.timestamp() * 1000),
        "event_time": now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3],
        "temperature": round(random.uniform(15, 30), 2),
        "humidity": round(random.uniform(30, 80), 2),
    }
    producer.send(TOPIC, value=msg)
    producer.flush()
    print(msg, flush=True)
    time.sleep(INTERVAL)

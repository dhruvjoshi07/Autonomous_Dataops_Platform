import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from dotenv import load_dotenv
from kafka import KafkaProducer


load_dotenv()

producer = KafkaProducer(
    bootstrap_servers=os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:19092",
    ),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

topic = os.getenv("RAW_TOPIC", "raw_events")
order_seq = 1000

print(
    f"[Producer] Streaming healthy events to '{topic}'... "
    "Press Ctrl+C to stop."
)

try:
    while True:
        order_seq += 1
        event = {
            "event_id": f"evt_{uuid.uuid4().hex[:10]}",
            "order_id": order_seq,
            "user_id": random.randint(100, 500),
            "amount": round(random.uniform(99.0, 4999.0), 2),
            "currency": random.choice(["INR", "USD"]),
            "status": random.choice(["PENDING", "PAID", "COMPLETED"]),
            "event_ts": datetime.now(timezone.utc).isoformat(),
        }
        producer.send(topic, value=event)
        print(
            f"Sent OK -> order_id={event['order_id']} "
            f"amount={event['amount']}"
        )
        time.sleep(1)
except KeyboardInterrupt:
    producer.flush()
    print("\n[Producer] Stopped cleanly.")

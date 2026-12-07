import json
import os
import sys
import uuid
from datetime import datetime, timezone

from dotenv import load_dotenv
from kafka import KafkaProducer


load_dotenv()

producer = KafkaProducer(
    bootstrap_servers=os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:19092",
    )
)
topic = os.getenv("RAW_TOPIC", "raw_events")


def inject_chaos(mode: str, count: int = 5):
    base = {
        "event_id": f"chaos_{uuid.uuid4().hex[:8]}",
        "order_id": 9001,
        "user_id": 777,
        "amount": 1250.0,
        "currency": "INR",
        "status": "PAID",
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }

    for index in range(count):
        payload = dict(base)
        payload["event_id"] = f"chaos_{uuid.uuid4().hex[:8]}"
        payload["order_id"] = 9001 + index

        if mode == "rename_column":
            payload["uid"] = payload.pop("user_id")
            raw_bytes = json.dumps(payload).encode("utf-8")
        elif mode == "type_shift":
            payload["amount"] = "1250.00 INR"
            raw_bytes = json.dumps(payload).encode("utf-8")
        elif mode == "null_spike":
            payload["user_id"] = None
            raw_bytes = json.dumps(payload).encode("utf-8")
        elif mode == "semantic_anomaly":
            payload["amount"] = -999.0
            raw_bytes = json.dumps(payload).encode("utf-8")
        elif mode == "pii_leak":
            payload["customer_email"] = "leak_user@example.com"
            raw_bytes = json.dumps(payload).encode("utf-8")
        elif mode == "corrupt_json":
            raw_bytes = b'{"order_id": 9001, "amount": BROKEN_JSON'
        else:
            raise ValueError(f"Unknown chaos mode: {mode}")

        producer.send(topic, value=raw_bytes)
        print(
            f"[CHAOS:{mode}] Injected -> "
            f"{raw_bytes.decode('utf-8', errors='replace')}"
        )

    producer.flush()


if __name__ == "__main__":
    modes = [
        "rename_column",
        "type_shift",
        "null_spike",
        "semantic_anomaly",
        "pii_leak",
        "corrupt_json",
    ]
    chosen = sys.argv[1] if len(sys.argv) > 1 else "all"
    if chosen == "all":
        for chaos_mode in modes:
            inject_chaos(chaos_mode, count=2)
    else:
        inject_chaos(chosen, count=3)

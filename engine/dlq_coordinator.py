import json
import os
import sys

from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from engine.memory import DataOpsMemory


LOCK_TTL_SECONDS = 300
DIAGNOSTIC_REQUESTS_STREAM = "diagnostic_requests"
PATCH_REUSE_REQUESTS_STREAM = "patch_reuse_requests"
PENDING_REPLAY_STREAM = "pending_replay"
PENDING_REPLAY_BY_FINGERPRINT = "pending_replay:"


def process_dlq_event(
    event,
    memory,
    lock_ttl_seconds=LOCK_TTL_SECONDS,
    similarity_threshold=0.92,
):
    for field in ("fingerprint", "error_category", "error_message"):
        if not isinstance(event.get(field), str) or not event[field]:
            raise ValueError(f"DLQ event requires a non-empty {field}")

    fingerprint = memory.get_fingerprint(event)
    event = dict(event)
    event["fingerprint"] = fingerprint
    lock_token = os.urandom(16).hex()

    if not memory.acquire_dedup_lock(
        fingerprint,
        ttl_seconds=lock_ttl_seconds,
        token=lock_token,
    ):
        event_json = json.dumps(event, sort_keys=True)
        global_message_id = memory.redis_client.xadd(
            PENDING_REPLAY_STREAM,
            {
                "fingerprint": fingerprint,
                "event": event_json,
            },
        )
        memory.redis_client.xadd(
            f"{PENDING_REPLAY_BY_FINGERPRINT}{fingerprint}",
            {
                "fingerprint": fingerprint,
                "original_stream_id": global_message_id,
                "event": event_json,
            },
        )
        return "pending_replay"

    try:
        match = memory.search_similar_fix(event, threshold=similarity_threshold)
        request = {
            "fingerprint": fingerprint,
            "event": event,
            "lock_token": lock_token,
        }
        if match is not None:
            request["semantic_match"] = match
            stream_name = PATCH_REUSE_REQUESTS_STREAM
            outcome = "patch_reuse_requested"
        else:
            stream_name = DIAGNOSTIC_REQUESTS_STREAM
            outcome = "diagnostic_requested"
        memory.redis_client.xadd(
            stream_name,
            {
                "fingerprint": fingerprint,
                "event": json.dumps(request, sort_keys=True),
            },
        )
    except Exception:
        memory.release_dedup_lock(fingerprint, token=lock_token)
        raise

    return outcome


def main():
    try:
        from kafka import KafkaConsumer
        from redis import Redis
    except ImportError as exc:
        raise RuntimeError(
            "Phase 3 dependencies are missing; install requirements.txt"
        ) from exc

    load_dotenv()
    topic = os.getenv("DLQ_TOPIC", "dlq_events")
    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:19092",
    )
    redis_url = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
    threshold = float(os.getenv("SEMANTIC_SIMILARITY_THRESHOLD", "0.92"))

    redis_client = Redis.from_url(redis_url, decode_responses=True)
    redis_client.ping()
    memory = DataOpsMemory(redis_client=redis_client)
    memory.ensure_schema()
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers.split(","),
        group_id=os.getenv("DLQ_CONSUMER_GROUP", "phase3-dlq-coordinator"),
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )

    print(
        f"[DLQ Coordinator] Listening on '{topic}'; "
        f"diagnostics -> '{DIAGNOSTIC_REQUESTS_STREAM}', "
        f"known fixes -> '{PATCH_REUSE_REQUESTS_STREAM}', "
        f"duplicates -> '{PENDING_REPLAY_STREAM}'"
    )
    try:
        for message in consumer:
            outcome = process_dlq_event(
                message.value,
                memory,
                similarity_threshold=threshold,
            )
            consumer.commit()
            print(
                f"[DLQ Coordinator] fingerprint="
                f"{memory.get_fingerprint(message.value)} "
                f"outcome={outcome}"
            )
    finally:
        consumer.close()
        redis_client.close()


if __name__ == "__main__":
    sys.exit(main())

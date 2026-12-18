import json
import os
import re
import sys
import time

from dotenv import load_dotenv
from redis.exceptions import ResponseError

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from engine.dlq_coordinator import PENDING_REPLAY_BY_FINGERPRINT
from engine.memory import DataOpsMemory
from worker.replay_worker import replay_fingerprint


INPUT_STREAM = "auto_replay_requests"
CONSUMER_GROUP = "phase7-auto-replay"
TELEMETRY_STREAM = "telemetry:agent_events"
FINGERPRINT_PATTERN = re.compile(r"^[0-9a-f]{64}$")
PREFIX_PATTERN = re.compile(r"^[0-9a-f]{8,64}$")


def resolve_fingerprint(redis_client, prefix, memory):
    if (
        not isinstance(prefix, str)
        or not PREFIX_PATTERN.fullmatch(prefix)
    ):
        raise ValueError(
            "Fingerprint prefix must contain 8 to 64 lowercase hex characters"
        )

    candidates = set(memory.find_fingerprints_by_prefix(prefix))
    for key in redis_client.scan_iter(
        match=f"{PENDING_REPLAY_BY_FINGERPRINT}{prefix}*"
    ):
        if isinstance(key, bytes):
            key = key.decode("ascii", errors="ignore")
        if (
            not isinstance(key, str)
            or not key.startswith(PENDING_REPLAY_BY_FINGERPRINT)
        ):
            continue
        fingerprint = key[len(PENDING_REPLAY_BY_FINGERPRINT) :]
        if (
            FINGERPRINT_PATTERN.fullmatch(fingerprint)
            and fingerprint.startswith(prefix)
        ):
            candidates.add(fingerprint)

    if not candidates:
        raise LookupError("No matching fingerprint was found")
    if len(candidates) != 1:
        raise ValueError("Fingerprint prefix is ambiguous")
    fingerprint = candidates.pop()
    if not FINGERPRINT_PATTERN.fullmatch(fingerprint):
        raise ValueError("Fingerprint lookup returned an invalid digest")
    return fingerprint


def _emit(redis_client, event):
    serialized = json.dumps(event, sort_keys=True)
    redis_client.xadd(
        TELEMETRY_STREAM,
        {"data": serialized},
        maxlen=1000,
    )
    redis_client.publish(TELEMETRY_STREAM, serialized)


def process_message(
    redis_client,
    message_id,
    fields,
    memory=None,
    replayer=None,
):
    prefix = fields.get("fingerprint_prefix")
    pr_number = fields.get("pr_number", "")
    memory = memory or DataOpsMemory(redis_client=redis_client)
    try:
        fingerprint = resolve_fingerprint(
            redis_client,
            prefix,
            memory,
        )
        replayed = (replayer or replay_fingerprint)(
            redis_client,
            fingerprint,
            memory=memory,
        )
    except Exception as exc:
        _emit(
            redis_client,
            {
                "stage": "auto_replay_failed",
                "status": "failed",
                "fingerprint": prefix if isinstance(prefix, str) else "",
                "pr_number": pr_number,
                "error_type": type(exc).__name__,
            },
        )
        raise

    _emit(
        redis_client,
        {
            "stage": "auto_replay_completed",
            "status": "completed",
            "fingerprint": fingerprint,
            "pr_number": pr_number,
            "records_replayed": replayed,
        },
    )
    redis_client.xack(INPUT_STREAM, CONSUMER_GROUP, message_id)
    return "completed"


def _ensure_group(redis_client):
    try:
        redis_client.xgroup_create(
            INPUT_STREAM,
            CONSUMER_GROUP,
            id="0",
            mkstream=True,
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def _read_messages(redis_client, consumer_name, count, block_ms):
    claimed = redis_client.xautoclaim(
        INPUT_STREAM,
        CONSUMER_GROUP,
        consumer_name,
        min_idle_time=max(block_ms * 2, 60_000),
        start_id="0-0",
        count=count,
    )
    claimed_messages = claimed[1] if len(claimed) > 1 else []
    if claimed_messages:
        return claimed_messages
    response = redis_client.xreadgroup(
        CONSUMER_GROUP,
        consumer_name,
        {INPUT_STREAM: ">"},
        count=count,
        block=block_ms,
    )
    return response[0][1] if response else []


def run_worker(
    redis_client=None,
    memory=None,
    replayer=None,
    consumer_name=None,
    block_ms=5000,
    count=1,
):
    if redis_client is None:
        from redis import Redis

        redis_client = Redis.from_url(
            os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
            decode_responses=True,
        )
    memory = memory or DataOpsMemory(redis_client=redis_client)
    consumer_name = consumer_name or f"phase7-replay-{os.getpid()}"
    _ensure_group(redis_client)
    while True:
        messages = _read_messages(
            redis_client,
            consumer_name,
            count,
            block_ms,
        )
        for message_id, fields in messages:
            try:
                process_message(
                    redis_client,
                    message_id,
                    fields,
                    memory=memory,
                    replayer=replayer,
                )
            except Exception as exc:
                print(
                    json.dumps(
                        {
                            "component": "auto-replay-listener",
                            "message_id": message_id,
                            "error_type": type(exc).__name__,
                        },
                        sort_keys=True,
                    )
                )
        if not messages:
            time.sleep(0.05)


def main():
    from redis import Redis

    load_dotenv()
    redis_client = Redis.from_url(
        os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
        decode_responses=True,
    )
    redis_client.ping()
    try:
        run_worker(redis_client=redis_client)
    finally:
        redis_client.close()


if __name__ == "__main__":
    main()

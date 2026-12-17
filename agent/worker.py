import json
import os
import sys
from contextlib import nullcontext
import time

from dotenv import load_dotenv
from redis.exceptions import ResponseError

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from agent.graph import SANDBOX_RETRY_STREAM, initial_state, run_swarm
from engine.memory import DataOpsMemory, LockHeartbeat


INPUT_STREAMS = (
    "diagnostic_requests",
    "patch_reuse_requests",
    SANDBOX_RETRY_STREAM,
)
SANDBOX_STREAM = "sandbox_verification_requests"
HUMAN_REVIEW_STREAM = "human_review_required"
CONSUMER_GROUP = "phase4-swarm"
TELEMETRY_CHANNEL = "telemetry:agent_events"


def _parse_request(fields):
    raw_event = fields.get("event")
    if not isinstance(raw_event, str):
        raise ValueError("Redis stream message is missing the event field")
    request = json.loads(raw_event)
    if not isinstance(request, dict):
        raise ValueError("Redis stream event must contain a JSON object")
    return request


def _parse_retry_request(fields):
    raw_request = fields.get("request")
    if not isinstance(raw_request, str):
        raise ValueError("Redis retry message is missing the request field")
    retry = json.loads(raw_request)
    if not isinstance(retry, dict):
        raise ValueError("Redis retry request must contain a JSON object")
    fingerprint = retry.get("fingerprint", fields.get("fingerprint"))
    event = retry.get("dlq_event")
    if not isinstance(event, dict):
        raise ValueError("Redis retry request is missing its sanitized event")
    attempt = retry.get("attempt")
    if isinstance(attempt, bool):
        raise ValueError("Redis retry request attempt must be a positive integer")
    try:
        attempt = int(attempt)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "Redis retry request attempt must be a positive integer"
        ) from exc
    if attempt < 1:
        raise ValueError("Redis retry request attempt must be a positive integer")
    return {
        "fingerprint": fingerprint,
        "lock_token": retry.get("lock_token"),
        "event": event,
        "attempt": attempt,
        "previous_patch": retry.get("previous_patch"),
        "sandbox_feedback": retry.get("sandbox_feedback"),
    }


def process_message(
    redis_client,
    input_stream,
    message_id,
    fields,
    workflow=None,
    memory=None,
):
    if input_stream == SANDBOX_RETRY_STREAM:
        request = _parse_retry_request(fields)
    else:
        request = _parse_request(fields)
    state = initial_state(request, input_stream)
    fingerprint = state["fingerprint"]
    token = state["lock_token"]
    lock_memory = memory or DataOpsMemory(redis_client=redis_client)
    ttl_seconds = int(os.getenv("LOCK_TTL_SECONDS", "300"))
    if hasattr(lock_memory, "renew_dedup_lock"):
        owns_lock = lock_memory.renew_dedup_lock(
            fingerprint,
            token,
            ttl_seconds=ttl_seconds,
        )
        if not owns_lock:
            owns_lock = lock_memory.acquire_dedup_lock(
                fingerprint,
                ttl_seconds=ttl_seconds,
                token=token,
            )
    else:
        owns_lock = True
    if not owns_lock:
        redis_client.xadd(
            HUMAN_REVIEW_STREAM,
            {
                "fingerprint": fingerprint,
                "request": json.dumps(
                    {
                        "fingerprint": fingerprint,
                        "status": "LOCK_OWNERSHIP_LOST",
                        "error_category": state["dlq_event"].get(
                            "error_category"
                        ),
                    },
                    sort_keys=True,
                ),
            },
        )
        redis_client.xack(input_stream, CONSUMER_GROUP, message_id)
        return "LOCK_OWNERSHIP_LOST"
    heartbeat = (
        LockHeartbeat(
            lock_memory,
            fingerprint,
            token,
            ttl_seconds=ttl_seconds,
        )
        if hasattr(lock_memory, "renew_dedup_lock")
        else nullcontext()
    )

    def publish_telemetry(event):
        serialized = json.dumps(
            {
                "fingerprint": fingerprint,
                **event,
            },
            sort_keys=True,
        )
        redis_client.xadd(TELEMETRY_CHANNEL, {"data": serialized}, maxlen=1000)
        redis_client.publish(TELEMETRY_CHANNEL, serialized)

    try:
        with heartbeat:
            if workflow is None:
                result = run_swarm(
                    request,
                    input_stream,
                    telemetry=publish_telemetry,
                )
            else:
                result = workflow(request, input_stream)
    except Exception as exc:
        failure = {
            "fingerprint": fingerprint,
            "status": "PHASE4_PROCESSING_FAILED",
            "error_type": type(exc).__name__,
            "input_stream": input_stream,
        }
        redis_client.xadd(
            HUMAN_REVIEW_STREAM,
            {
                "fingerprint": fingerprint,
                "request": json.dumps(failure, sort_keys=True),
            },
        )
        publish_telemetry(
            {
                "stage": "processing_failed",
                "success": False,
                "error_type": type(exc).__name__,
            }
        )
        redis_client.xack(input_stream, CONSUMER_GROUP, message_id)
        released = lock_memory.release_dedup_lock(
            fingerprint,
            token=token,
        )
        print(
            json.dumps(
                {
                    "fingerprint": fingerprint,
                    "status": "PHASE4_PROCESSING_FAILED",
                    "error_type": type(exc).__name__,
                    "lock_released": bool(released),
                },
                sort_keys=True,
            )
        )
        return "PHASE4_PROCESSING_FAILED"

    if result["status"] == "READY_FOR_SANDBOX":
        handoff_ttl = int(
            os.getenv("SANDBOX_QUEUE_LOCK_TTL_SECONDS", "3600")
        )
        if hasattr(lock_memory, "renew_dedup_lock") and not (
            lock_memory.renew_dedup_lock(
                fingerprint,
                token,
                ttl_seconds=handoff_ttl,
            )
        ):
            raise RuntimeError("Could not renew the lock for sandbox handoff")
        sanitized_event = {
            "error_category": result["dlq_event"].get("error_category"),
            "error_message": result.get("sanitized_error_message", ""),
            "raw_data": result["masked_payload"],
        }
        redis_client.xadd(
            SANDBOX_STREAM,
            {
                "fingerprint": fingerprint,
                "request": json.dumps(
                    {
                        "fingerprint": fingerprint,
                        "lock_token": token,
                        "dlq_event": sanitized_event,
                        "masked_payload": result["masked_payload"],
                        "proposed_code": result["proposed_code"],
                        "root_cause": result.get("root_cause", ""),
                        "change_summary": result.get("change_summary", ""),
                        "confidence_score": result["confidence_score"],
                        "input_stream": input_stream,
                        "semantic_match": result.get("semantic_match"),
                        "attempt": result.get(
                            "attempt",
                            request.get("attempt", 0),
                        ),
                    },
                    sort_keys=True,
                ),
            },
        )
    elif result["status"] == "ESCALATE_HUMAN":
        redis_client.xadd(
            HUMAN_REVIEW_STREAM,
            {
                "fingerprint": fingerprint,
                "request": json.dumps(
                    {
                        "fingerprint": fingerprint,
                        "masked_payload": result.get("masked_payload"),
                        "error_category": result["dlq_event"].get(
                            "error_category"
                        ),
                        "proposed_code": result.get("proposed_code"),
                        "ast_errors": result.get("ast_errors", []),
                        "pii_violations": result.get("pii_violations", []),
                        "confidence_score": result["confidence_score"],
                        "retry_count": result["retry_count"],
                    },
                    sort_keys=True,
                ),
            },
        )
    elif result["status"] == "DROP_TO_DLQ":
        pass
    else:
        raise RuntimeError(f"Unrecognized Phase 4 state: {result['status']}")

    redis_client.xack(input_stream, CONSUMER_GROUP, message_id)
    if result["status"] in {"ESCALATE_HUMAN", "DROP_TO_DLQ"}:
        lock_memory.release_dedup_lock(fingerprint, token=token)
    return result["status"]


def _ensure_group(redis_client, stream):
    try:
        redis_client.xgroup_create(
            stream,
            CONSUMER_GROUP,
            id="0",
            mkstream=True,
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def _read_messages(redis_client, consumer_name, stream, block_ms, count):
    claimed = redis_client.xautoclaim(
        stream,
        CONSUMER_GROUP,
        consumer_name,
        min_idle_time=block_ms * 2,
        start_id="0-0",
        count=count,
    )
    claimed_messages = claimed[1] if len(claimed) > 1 else []
    if claimed_messages:
        return claimed_messages
    response = redis_client.xreadgroup(
        CONSUMER_GROUP,
        consumer_name,
        {stream: ">"},
        count=count,
        block=block_ms,
    )
    return response[0][1] if response else []


def run_worker(
    redis_client=None,
    workflow=None,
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
    consumer_name = consumer_name or f"phase4-{os.getpid()}"
    for stream in INPUT_STREAMS:
        _ensure_group(redis_client, stream)

    while True:
        received = False
        for stream in INPUT_STREAMS:
            messages = _read_messages(
                redis_client,
                consumer_name,
                stream,
                block_ms,
                count,
            )
            for message_id, fields in messages:
                received = True
                process_message(
                    redis_client,
                    stream,
                    message_id,
                    fields,
                    workflow=workflow,
                )
        if not received:
            time.sleep(0.05)


def main():
    load_dotenv()
    run_worker()


if __name__ == "__main__":
    main()

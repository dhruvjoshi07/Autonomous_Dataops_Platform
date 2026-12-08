import json
import os
import sys
import time
import uuid

from dotenv import load_dotenv
from redis.exceptions import ResponseError

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from engine.memory import DataOpsMemory, LockHeartbeat
from gitops.pr_manager import create_pull_request
from sandbox.sandbox_runner import run_verification


INPUT_STREAM = "sandbox_verification_requests"
HUMAN_REVIEW_STREAM = "human_review_required"
TELEMETRY_CHANNEL = "telemetry:agent_events"
CONSUMER_GROUP = "phase5-sandbox"


def _parse_request(fields):
    raw_request = fields.get("request")
    if not isinstance(raw_request, str):
        raise ValueError("Sandbox stream message is missing the request field")
    request = json.loads(raw_request)
    if not isinstance(request, dict):
        raise ValueError("Sandbox request must be a JSON object")
    return request


def _publish(redis_client, fingerprint, stage, **details):
    serialized = json.dumps(
        {
            "fingerprint": fingerprint,
            "stage": stage,
            **details,
        },
        sort_keys=True,
    )
    redis_client.xadd(TELEMETRY_CHANNEL, {"data": serialized}, maxlen=1000)
    redis_client.publish(TELEMETRY_CHANNEL, serialized)


def process_message(
    redis_client,
    message_id,
    fields,
    memory=None,
    verifier=None,
    gitops=None,
):
    request = _parse_request(fields)
    fingerprint = request.get("fingerprint")
    token = request.get("lock_token")
    if not isinstance(fingerprint, str) or not fingerprint:
        raise ValueError("Sandbox request requires a fingerprint")
    if not isinstance(token, str) or not token:
        raise ValueError("Sandbox request requires its lock token")
    memory = memory or DataOpsMemory(redis_client=redis_client)
    ttl_seconds = int(os.getenv("LOCK_TTL_SECONDS", "300"))
    owns_lock = memory.renew_dedup_lock(
        fingerprint,
        token,
        ttl_seconds=ttl_seconds,
    ) or memory.acquire_dedup_lock(
        fingerprint,
        ttl_seconds=ttl_seconds,
        token=token,
    )
    if not owns_lock:
        redis_client.xadd(
            HUMAN_REVIEW_STREAM,
            {
                "fingerprint": fingerprint,
                "request": json.dumps(
                    {
                        "fingerprint": fingerprint,
                        "status": "LOCK_OWNERSHIP_LOST",
                        "masked_payload": request.get("masked_payload"),
                    },
                    sort_keys=True,
                ),
            },
        )
        _publish(
            redis_client,
            fingerprint,
            "lock_conflict",
            status="LOCK_OWNERSHIP_LOST",
        )
        redis_client.xack(INPUT_STREAM, CONSUMER_GROUP, message_id)
        return "LOCK_OWNERSHIP_LOST"

    started_at = time.perf_counter()
    try:
        with LockHeartbeat(
            memory,
            fingerprint,
            token,
            ttl_seconds=ttl_seconds,
        ):
            verification = (verifier or run_verification)(request)
            _publish(
                redis_client,
                fingerprint,
                "sandbox",
                latency_ms=round((time.perf_counter() - started_at) * 1000, 2),
                passed=verification.get("passed") is True,
                report=verification.get("report", {}),
            )
            if verification.get("passed") is not True:
                redis_client.xadd(
                    HUMAN_REVIEW_STREAM,
                    {
                        "fingerprint": fingerprint,
                        "request": json.dumps(
                            {
                                "fingerprint": fingerprint,
                                "status": "SANDBOX_FAILED",
                                "masked_payload": request.get("masked_payload"),
                                "confidence_score": request.get(
                                    "confidence_score"
                                ),
                                "sandbox_report": verification.get(
                                    "report",
                                    {},
                                ),
                            },
                            sort_keys=True,
                        ),
                    },
                )
                status = "SANDBOX_FAILED"
            else:
                create_pr = gitops or create_pull_request
                pr_result = create_pr(request, verification)
                memory.save_resolved_fix(
                    fingerprint,
                    request.get("dlq_event", {}),
                    request["proposed_code"],
                    pr_url=pr_result.get("pr_url", ""),
                )
                _publish(
                    redis_client,
                    fingerprint,
                    "gitops",
                    status=pr_result["status"],
                    pr_url=pr_result.get("pr_url", ""),
                )
                status = pr_result["status"]
        redis_client.xack(INPUT_STREAM, CONSUMER_GROUP, message_id)
        if not memory.release_dedup_lock(fingerprint, token=token):
            raise RuntimeError("Could not release lock after Phase 5 terminal state")
        return status
    except Exception:
        memory.release_dedup_lock(fingerprint, token=token)
        raise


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
    consumer_name = consumer_name or f"phase5-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    _ensure_group(redis_client)
    while True:
        messages = _read_messages(
            redis_client,
            consumer_name,
            count,
            block_ms,
        )
        for message_id, fields in messages:
            process_message(redis_client, message_id, fields)
        if not messages:
            time.sleep(0.05)


def main():
    load_dotenv()
    run_worker()


if __name__ == "__main__":
    main()

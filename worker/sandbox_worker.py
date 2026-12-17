import json
import os
import re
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
RETRY_STREAM = os.getenv("SANDBOX_RETRY_STREAM", "sandbox_retry_requests")
MAX_REFLEXION_ATTEMPTS = int(os.getenv("MAX_REFLEXION_ATTEMPTS", "2"))
TELEMETRY_CHANNEL = "telemetry:agent_events"
CONSUMER_GROUP = "phase5-sandbox"
SAFE_FAILURE_LABELS = {
    "golden_regression",
    "invalid_sandbox_report",
    "quality_assertion",
    "sandbox_timeout",
}
SAFE_ERROR_TYPES = {
    "AssertionError",
    "JSONDecodeError",
    "KeyError",
    "RuntimeError",
    "TimeoutError",
    "TypeError",
    "ValueError",
}
SAFE_ASSERTIONS = {
    "contract_validation",
    "event_id_present",
    "golden_record_field",
    "golden_record_fields",
    "golden_record_shape",
    "non_negative_amount",
    "result_shape",
    "valid_record_flag",
}
SAFE_FIELDS = {
    "event_id",
    "order_id",
    "user_id",
    "amount",
    "currency",
    "status",
    "event_ts",
}
SAFE_TYPES = {
    "bool",
    "dict",
    "float",
    "int",
    "list",
    "missing",
    "NoneType",
    "other",
    "str",
}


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


def build_sanitized_feedback(report):
    if not isinstance(report, dict):
        return "sandbox_verification_failed"
    parts = []
    error_type = report.get("error_type")
    if isinstance(error_type, str) and error_type in SAFE_ERROR_TYPES:
        parts.append(f"error_type={error_type}")
    labels = []
    reason = report.get("reason")
    if isinstance(reason, str) and reason in SAFE_FAILURE_LABELS:
        labels.append(reason)
    assertions = report.get("failed_assertions")
    if isinstance(assertions, list):
        labels.extend(
            item
            for item in assertions
            if isinstance(item, str) and item in SAFE_FAILURE_LABELS
        )
    stderr_summary = report.get("stderr_summary")
    if isinstance(stderr_summary, str):
        labels.extend(
            label
            for label in sorted(SAFE_FAILURE_LABELS)
            if re.search(rf"\b{re.escape(label)}\b", stderr_summary[-300:])
        )
    if labels:
        parts.append(
            f"failed_assertions={','.join(list(dict.fromkeys(labels))[:5])}"
        )
    if (
        isinstance(report.get("reason"), str)
        and report["reason"] in SAFE_FAILURE_LABELS
    ):
        assertion = report.get("assertion_name")
        if isinstance(assertion, str) and assertion in SAFE_ASSERTIONS:
            parts.append(f"assertion={assertion}")
        field_path = report.get("field_path")
        allowed_paths = {"result", "is_valid", "record"} | {
            f"record.{field}" for field in SAFE_FIELDS
        }
        if isinstance(field_path, str) and field_path in allowed_paths:
            parts.append(f"field={field_path}")
        for key in ("expected_type", "actual_type"):
            value = report.get(key)
            if isinstance(value, str) and value in SAFE_TYPES:
                parts.append(f"{key}={value}")
        for key in ("expected_state", "actual_state", "mismatch_kind"):
            value = report.get(key)
            if isinstance(value, str) and value in {
                "false",
                "missing",
                "other",
                "true",
                "type_mismatch",
                "unexpected_fields",
                "value_mismatch",
            }:
                parts.append(f"{key}={value}")
        missing_keys = report.get("missing_keys")
        if isinstance(missing_keys, list):
            safe_missing = [
                key
                for key in missing_keys
                if isinstance(key, str) and key in SAFE_FIELDS
            ][:7]
            if safe_missing:
                parts.append(f"missing_keys={','.join(safe_missing)}")
        validator = report.get("validator")
        if isinstance(validator, str) and validator in {
            "additionalProperties",
            "enum",
            "format",
            "maximum",
            "minimum",
            "other",
            "required",
            "type",
        }:
            parts.append(f"validator={validator}")
        if report.get("constraint") == "minimum:0":
            parts.append("constraint=minimum:0")
    return " | ".join(parts) or "sandbox_verification_failed"


def _request_attempt(request):
    attempt = request.get("attempt", 0)
    if isinstance(attempt, bool):
        raise ValueError("Sandbox request attempt must be a non-negative integer")
    try:
        parsed = int(attempt)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "Sandbox request attempt must be a non-negative integer"
        ) from exc
    if parsed < 0 or str(parsed) != str(attempt):
        raise ValueError("Sandbox request attempt must be a non-negative integer")
    return parsed


def handle_sandbox_failure(
    redis_client,
    request,
    report,
    emit_event=None,
    retry_allowed=True,
):
    attempt = _request_attempt(request)
    feedback = build_sanitized_feedback(report)
    previous_patch = request.get("proposed_code")
    can_retry = (
        retry_allowed
        and attempt < MAX_REFLEXION_ATTEMPTS
        and isinstance(previous_patch, str)
        and bool(previous_patch.strip())
    )
    fingerprint = request.get("fingerprint", "")
    if can_retry:
        retry_payload = {
            **request,
            "attempt": str(attempt + 1),
            "previous_patch": previous_patch,
            "sandbox_feedback": feedback,
            "retry_reason": "reflexion_self_correction",
        }
        redis_client.xadd(
            RETRY_STREAM,
            {
                "fingerprint": fingerprint,
                "request": json.dumps(retry_payload, sort_keys=True),
            },
        )
        if emit_event is not None:
            emit_event(
                stage="reflexion_retry_queued",
                status="retrying",
                fingerprint=fingerprint,
                attempt=attempt + 1,
                reason=feedback,
            )
        return "retrying"

    review_request = {
        "fingerprint": fingerprint,
        "status": "SANDBOX_FAILED",
        "masked_payload": request.get("masked_payload"),
        "confidence_score": request.get("confidence_score"),
        "final_reason": feedback,
        "attempts_exhausted": str(attempt),
    }
    if not retry_allowed:
        review_request["status"] = "LOCK_OWNERSHIP_LOST"
    redis_client.xadd(
        HUMAN_REVIEW_STREAM,
        {
            "fingerprint": fingerprint,
            "request": json.dumps(review_request, sort_keys=True),
        },
    )
    if emit_event is not None:
        emit_event(
            stage="human_review_required",
            status="exhausted" if retry_allowed else "lock_ownership_lost",
            fingerprint=fingerprint,
            attempt=attempt,
            reason=feedback,
        )
    return "human_review" if retry_allowed else "LOCK_OWNERSHIP_LOST"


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
            passed = verification.get("passed") is True
            report = verification.get("report", {})
            if passed:
                _publish(
                    redis_client,
                    fingerprint,
                    "sandbox",
                    latency_ms=round(
                        (time.perf_counter() - started_at) * 1000,
                        2,
                    ),
                    passed=True,
                    report=report,
                )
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
            else:
                attempt = _request_attempt(request)
                retry_available = (
                    attempt < MAX_REFLEXION_ATTEMPTS
                    and bool(request.get("proposed_code"))
                )
                lock_ttl = ttl_seconds
                if retry_available:
                    lock_ttl = max(
                        ttl_seconds,
                        int(
                            os.getenv(
                                "SANDBOX_QUEUE_LOCK_TTL_SECONDS",
                                "3600",
                            )
                        ),
                    )
                owns_lock = memory.renew_dedup_lock(
                    fingerprint,
                    token,
                    ttl_seconds=lock_ttl,
                )
                safe_feedback = build_sanitized_feedback(report)
                _publish(
                    redis_client,
                    fingerprint,
                    "sandbox",
                    latency_ms=round(
                        (time.perf_counter() - started_at) * 1000,
                        2,
                    ),
                    passed=False,
                    failure_summary=safe_feedback,
                )
                status = handle_sandbox_failure(
                    redis_client,
                    request,
                    report,
                    emit_event=lambda **details: _publish(
                        redis_client,
                        fingerprint,
                        details.pop("stage"),
                        **{
                            key: value
                            for key, value in details.items()
                            if key != "fingerprint"
                        },
                    ),
                    retry_allowed=owns_lock,
                )
        redis_client.xack(INPUT_STREAM, CONSUMER_GROUP, message_id)
        if status == "retrying":
            return status
        if status == "LOCK_OWNERSHIP_LOST":
            return status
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

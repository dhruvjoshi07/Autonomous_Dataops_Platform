import hashlib
import json
import unittest

from engine.dlq_coordinator import (
    DIAGNOSTIC_REQUESTS_STREAM,
    LOCK_TTL_SECONDS,
    PATCH_REUSE_REQUESTS_STREAM,
    PENDING_REPLAY_STREAM,
    process_dlq_event,
)


class FakeRedis:
    def __init__(self):
        self.locks = {}
        self.streams = {}
        self.set_calls = []
        self.released = []

    def set(self, key, value, nx, ex):
        self.set_calls.append((key, value, nx, ex))
        if nx and key in self.locks:
            return False
        self.locks[key] = value
        return True

    def xadd(self, stream, fields):
        self.streams.setdefault(stream, []).append(fields)
        return str(len(self.streams[stream]))

    def eval(self, script, key_count, key, token):
        self.released.append((key, token))
        if self.locks.get(key) == token:
            del self.locks[key]
            return 1
        return 0


class FakeMemory:
    def __init__(self, redis_client, result=None, error=None):
        self.redis_client = redis_client
        self.result = result
        self.error = error
        self.events = []
        self.locks = {}

    def get_fingerprint(self, event):
        keys = sorted(event.get("raw_data", {}).keys())
        error_type = event.get("error_type", "ValidationError")
        signature = (
            f"{event['error_category']}|{','.join(keys)}|{error_type}"
        )
        return hashlib.sha256(signature.encode("utf-8")).hexdigest()

    def acquire_dedup_lock(self, fingerprint, ttl_seconds, token):
        acquired = self.redis_client.set(
            f"lock:fp:{fingerprint}",
            token,
            nx=True,
            ex=ttl_seconds,
        )
        if acquired:
            self.locks[fingerprint] = token
        return acquired

    def release_dedup_lock(self, fingerprint, token):
        return self.redis_client.eval(
            "release", 1, f"lock:fp:{fingerprint}", token
        )

    def search_similar_fix(self, event, threshold):
        self.events.append(event)
        if self.error:
            raise self.error
        return self.result


class DlqCoordinatorTests(unittest.TestCase):
    def setUp(self):
        self.event = {
            "fingerprint": "a8f91c2e12345678",
            "error_category": "SCHEMA_DRIFT_REQUIRED",
            "error_message": "'user_id' is a required property",
            "error_type": "ValidationError",
            "raw_data": {"uid": 777},
        }
        self.redis = FakeRedis()
        self.memory = FakeMemory(
            self.redis,
            result={
                "matched_fingerprint": "known-fingerprint",
                "similarity": 0.95,
                "patch_code": "rename uid to user_id",
            },
        )

    def test_known_pattern_routes_to_patch_reuse_stream(self):
        outcome = process_dlq_event(self.event, self.memory)

        self.assertEqual(outcome, "patch_reuse_requested")
        fingerprint = self.memory.get_fingerprint(self.event)
        self.assertEqual(
            self.redis.set_calls[0][0],
            f"lock:fp:{fingerprint}",
        )
        self.assertTrue(self.redis.set_calls[0][2])
        self.assertEqual(self.redis.set_calls[0][3], LOCK_TTL_SECONDS)
        queued = self.redis.streams[PATCH_REUSE_REQUESTS_STREAM][0]
        request = json.loads(queued["event"])
        self.assertEqual(request["semantic_match"]["patch_code"], "rename uid to user_id")
        self.assertEqual(request["fingerprint"], fingerprint)
        self.assertEqual(request["event"]["raw_data"], {"uid": 777})
        self.assertIn("lock_token", request)
        self.assertNotIn(DIAGNOSTIC_REQUESTS_STREAM, self.redis.streams)
        self.assertNotIn(PENDING_REPLAY_STREAM, self.redis.streams)

    def test_duplicate_fingerprint_goes_to_pending_replay(self):
        fingerprint = self.memory.get_fingerprint(self.event)
        self.redis.locks[f"lock:fp:{fingerprint}"] = "held"

        outcome = process_dlq_event(self.event, self.memory)

        self.assertEqual(outcome, "pending_replay")
        self.assertEqual(len(self.redis.streams[PENDING_REPLAY_STREAM]), 1)
        self.assertIn(f"pending_replay:{fingerprint}", self.redis.streams)
        self.assertNotIn(DIAGNOSTIC_REQUESTS_STREAM, self.redis.streams)
        queued = self.redis.streams[PENDING_REPLAY_STREAM][0]
        replay_event = json.loads(queued["event"])
        self.assertEqual(queued["fingerprint"], fingerprint)
        self.assertEqual(replay_event["raw_data"], {"uid": 777})
        self.assertEqual(self.memory.events, [])

    def test_memory_failure_releases_only_this_lock_and_propagates(self):
        self.memory.error = RuntimeError("database unavailable")

        with self.assertRaisesRegex(RuntimeError, "database unavailable"):
            process_dlq_event(self.event, self.memory)

        self.assertEqual(len(self.redis.released), 1)

    def test_novel_error_routes_to_diagnostic_stream(self):
        self.memory.result = None

        outcome = process_dlq_event(self.event, self.memory)

        self.assertEqual(outcome, "diagnostic_requested")
        self.assertIn(DIAGNOSTIC_REQUESTS_STREAM, self.redis.streams)
        self.assertNotIn(PATCH_REUSE_REQUESTS_STREAM, self.redis.streams)

    def test_missing_fingerprint_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            process_dlq_event(
                {"error_category": "x", "error_message": "y"},
                self.memory,
            )


if __name__ == "__main__":
    unittest.main()

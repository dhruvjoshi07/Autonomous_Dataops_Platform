import json
import unittest

from agent.ast_validator import validate_replacement
from agent.graph import (
    CONFIDENCE_THRESHOLD,
    build_graph,
    initial_state,
)
from agent.worker import (
    HUMAN_REVIEW_STREAM,
    SANDBOX_STREAM,
    process_message,
)


ORIGINAL = """\
def transform(raw_dict):
    return raw_dict
"""

VALID_PATCH = """\
def transform(raw_dict):
    if not isinstance(raw_dict, dict):
        raise ValueError("record must be an object")
    return {"user_id": raw_dict.get("uid")}
"""

GRAPH_PATCH = """\
def process_and_validate_record(raw_json_str: str) -> dict:
    if not isinstance(raw_json_str, str):
        raise ValueError("record must be text")
    return {"is_valid": False, "dlq_payload": {}}
"""


class FakeRedis:
    def __init__(self):
        self.streams = {}
        self.acked = []
        self.values = {}
        self.published = []

    def xadd(self, stream, fields, maxlen=None):
        self.streams.setdefault(stream, []).append(fields)
        return str(len(self.streams[stream]))

    def set(self, key, value, nx, ex):
        if nx and key in self.values:
            return False
        self.values[key] = value
        return True

    def eval(self, script, key_count, key, token, *args):
        if self.values.get(key) != token:
            return 0
        if "PEXPIRE" in script:
            return 1
        del self.values[key]
        return 1

    def xack(self, stream, group, message_id):
        self.acked.append((stream, group, message_id))
        return 1

    def publish(self, channel, message):
        self.published.append((channel, message))


class AstValidatorTests(unittest.TestCase):
    def validate(self, code, payload=None):
        return validate_replacement(
            ORIGINAL,
            code,
            "transform",
            sample_payload=payload,
        )

    def test_clean_column_rename_function_passes(self):
        errors, pii, _ = self.validate(VALID_PATCH, {"uid": "value-unique"})
        self.assertEqual(errors, [])
        self.assertEqual(pii, [])

    def test_syntax_error_is_rejected(self):
        errors, _, _ = self.validate("def transform(raw_dict):\n return (")
        self.assertTrue(any("Invalid replacement function" in error for error in errors))

    def test_forbidden_imports_calls_and_signature_changes_are_rejected(self):
        cases = [
            "import os\ndef transform(raw_dict):\n return raw_dict",
            "def transform(raw_dict):\n return eval('1')",
            "def transform(other):\n return other",
            "def transform(raw_dict):\n return open('data.txt')",
        ]
        for code in cases:
            with self.subTest(code=code):
                errors, _, _ = self.validate(code)
                self.assertTrue(errors)

    def test_raw_pii_logging_and_sample_literals_are_rejected(self):
        cases = [
            "def transform(raw_dict):\n print(raw_data)\n return raw_dict",
            "def transform(raw_dict):\n logger.info(user_id)\n return raw_dict",
            'def transform(raw_dict):\n return "private@example.test"',
            "def transform(raw_dict):\n return 987654321",
        ]
        for code in cases:
            with self.subTest(code=code):
                errors, pii, _ = self.validate(
                    code,
                    {
                        "email": "private@example.test",
                        "user_id": 987654321,
                    },
                )
                self.assertTrue(pii or errors)

    def test_broad_silent_exception_handler_is_rejected(self):
        code = (
            "def transform(raw_dict):\n"
            " try:\n"
            "  return raw_dict\n"
            " except Exception:\n"
            "  pass\n"
        )
        errors, _, _ = self.validate(code)
        self.assertTrue(any("raise ValueError" in error for error in errors))

        returns_none = (
            "def transform(raw_dict):\n"
            " try:\n"
            "  return raw_dict\n"
            " except:\n"
            "  return None\n"
        )
        errors, _, _ = self.validate(returns_none)
        self.assertTrue(errors)


class GraphRoutingTests(unittest.TestCase):
    def setUp(self):
        self.message = {
            "fingerprint": "a" * 64,
            "lock_token": "owner-token",
            "event": {
                "error_category": "SCHEMA_DRIFT_REQUIRED",
                "error_message": "'email' private@example.test value-unique is invalid",
                "raw_data": {
                    "email": "private@example.test",
                    "uid": "value-unique",
                },
                "traceback": "sensitive@example.test",
            },
        }

    def test_initial_state_requires_lock_token_and_cached_patch(self):
        with self.assertRaisesRegex(ValueError, "lock token"):
            initial_state(
                {"fingerprint": "f", "event": {}},
                "diagnostic_requests",
            )
        with self.assertRaisesRegex(ValueError, "patch_code"):
            initial_state(
                {
                    "fingerprint": "f",
                    "lock_token": "token",
                    "event": {},
                },
                "patch_reuse_requests",
            )

    def test_diagnostic_graph_sanitizes_context_and_retries_to_sandbox(self):
        author_calls = []
        judge_scores = iter([0.5, 0.99])

        def author(state):
            author_calls.append(state)
            return {
                "updated_code": GRAPH_PATCH,
                "root_cause": "renamed field for private@example.test",
                "change_summary": "map value-unique to user_id",
            }

        workflow = build_graph(
            author=author,
            judge=lambda state: next(judge_scores),
        )
        result = workflow.invoke(
            initial_state(self.message, "diagnostic_requests")
        )

        self.assertEqual(result["status"], "READY_FOR_SANDBOX")
        self.assertEqual(result["retry_count"], 1)
        self.assertGreaterEqual(
            result["confidence_score"],
            CONFIDENCE_THRESHOLD,
        )
        self.assertEqual(len(author_calls), 2)
        self.assertNotIn("private@example.test", result["root_cause"])
        self.assertNotIn("value-unique", result["change_summary"])
        self.assertNotIn(
            "private@example.test",
            json.dumps(author_calls[0]["masked_payload"]),
        )
        self.assertNotIn(
            "value-unique",
            author_calls[0]["sanitized_error_message"],
        )
        self.assertEqual(
            author_calls[0]["masked_payload"]["email"],
            "<PII_MASKED>",
        )

    def test_null_payload_is_classified_as_semantic_rule(self):
        message = dict(self.message)
        message["event"] = {
            **self.message["event"],
            "raw_data": {"user_id": None},
        }
        workflow = build_graph(
            author=lambda state: {
                "updated_code": GRAPH_PATCH,
                "root_cause": "null user id",
                "change_summary": "validate user id",
            },
            judge=lambda state: 0.99,
        )
        result = workflow.invoke(
            initial_state(message, "diagnostic_requests")
        )
        self.assertEqual(result["error_classification"], "SEMANTIC_RULE")

    def test_cached_patch_skips_author_and_judge(self):
        def unexpected(*args):
            raise AssertionError("cached fix must not call an LLM")

        message = dict(self.message)
        message["semantic_match"] = {"patch_code": GRAPH_PATCH}
        workflow = build_graph(author=unexpected, judge=unexpected)
        result = workflow.invoke(
            initial_state(message, "patch_reuse_requests")
        )

        self.assertEqual(result["status"], "READY_FOR_SANDBOX")
        self.assertGreaterEqual(
            result["confidence_score"],
            CONFIDENCE_THRESHOLD,
        )
        self.assertLess(result["confidence_score"], 1.0)
        self.assertTrue(result["used_cached_patch"])

    def test_corrupt_json_routes_to_existing_dlq_without_authoring(self):
        def unexpected(*args):
            raise AssertionError("unrecoverable input must not call an LLM")

        message = dict(self.message)
        message["event"] = {
            "error_category": "CORRUPT_JSON",
            "error_message": "invalid JSON",
            "raw_data": "\x00\x01bad",
            "traceback": "",
        }
        workflow = build_graph(author=unexpected, judge=unexpected)
        result = workflow.invoke(
            initial_state(message, "diagnostic_requests")
        )
        self.assertEqual(result["status"], "DROP_TO_DLQ")

    def test_low_confidence_after_three_attempts_escalates(self):
        workflow = build_graph(
            author=lambda state: {
                "updated_code": GRAPH_PATCH,
                "root_cause": "test",
                "change_summary": "test",
            },
            judge=lambda state: 0.1,
        )
        result = workflow.invoke(
            initial_state(self.message, "diagnostic_requests")
        )
        self.assertEqual(result["status"], "ESCALATE_HUMAN")
        self.assertEqual(result["retry_count"], 3)

    def test_worker_sends_masked_payload_to_sandbox_queue(self):
        redis_client = FakeRedis()
        result = {
            "status": "READY_FOR_SANDBOX",
            "fingerprint": self.message["fingerprint"],
            "lock_token": self.message["lock_token"],
            "dlq_event": self.message["event"],
            "masked_payload": {"email": "<PII_MASKED>"},
            "sanitized_error_message": "email <EMAIL_REDACTED> is invalid",
            "proposed_code": VALID_PATCH,
            "root_cause": "",
            "change_summary": "",
            "confidence_score": 0.9,
            "semantic_match": None,
        }

        def fake_workflow(request, stream):
            return result

        status = process_message(
            redis_client,
            "diagnostic_requests",
            "1-0",
            {"event": json.dumps(self.message)},
            workflow=fake_workflow,
        )

        payload = json.loads(
            redis_client.streams[SANDBOX_STREAM][0]["request"]
        )
        self.assertEqual(status, "READY_FOR_SANDBOX")
        self.assertNotIn(
            "private@example.test",
            json.dumps(payload),
        )
        self.assertNotIn(
            "sensitive@example.test",
            json.dumps(payload),
        )
        self.assertEqual(
            redis_client.acked,
            [("diagnostic_requests", "phase4-swarm", "1-0")],
        )

    def test_worker_escalation_releases_lock_before_ack(self):
        redis_client = FakeRedis()
        result = {
            "status": "ESCALATE_HUMAN",
            "fingerprint": self.message["fingerprint"],
            "lock_token": self.message["lock_token"],
            "dlq_event": self.message["event"],
            "masked_payload": {"email": "<PII_MASKED>"},
            "confidence_score": 0.2,
            "retry_count": 3,
            "ast_errors": ["unsafe"],
            "pii_violations": [],
        }

        class LockMemory:
            def __init__(self):
                self.released = None

            def release_dedup_lock(self, fingerprint, token):
                self.released = (fingerprint, token)
                return True

        lock_memory = LockMemory()

        def fake_workflow(request, stream):
            return result

        status = process_message(
            redis_client,
            "diagnostic_requests",
            "1-0",
            {"event": json.dumps(self.message)},
            workflow=fake_workflow,
            memory=lock_memory,
        )
        review_request = json.loads(
            redis_client.streams[HUMAN_REVIEW_STREAM][0]["request"]
        )
        self.assertEqual(status, "ESCALATE_HUMAN")
        self.assertNotIn("dlq_event", review_request)
        self.assertEqual(
            lock_memory.released,
            (self.message["fingerprint"], self.message["lock_token"]),
        )

    def test_worker_routes_provider_error_to_review_without_exposing_message(self):
        redis_client = FakeRedis()

        class LockMemory:
            def __init__(self):
                self.released = None

            def release_dedup_lock(self, fingerprint, token):
                self.released = (fingerprint, token)
                return True

        lock_memory = LockMemory()

        def failing_workflow(request, stream):
            raise RuntimeError("provider response may contain sensitive details")

        status = process_message(
            redis_client,
            "diagnostic_requests",
            "1-0",
            {"event": json.dumps(self.message)},
            workflow=failing_workflow,
            memory=lock_memory,
        )
        review_request = json.loads(
            redis_client.streams[HUMAN_REVIEW_STREAM][0]["request"]
        )
        self.assertEqual(status, "PHASE4_PROCESSING_FAILED")
        self.assertNotIn("sensitive details", json.dumps(review_request))
        self.assertEqual(review_request["error_type"], "RuntimeError")
        self.assertEqual(
            redis_client.acked,
            [("diagnostic_requests", "phase4-swarm", "1-0")],
        )
        self.assertEqual(
            lock_memory.released,
            (self.message["fingerprint"], self.message["lock_token"]),
        )


if __name__ == "__main__":
    unittest.main()

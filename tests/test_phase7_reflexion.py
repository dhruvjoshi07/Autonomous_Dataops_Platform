import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from agent.graph import GeminiModel, build_graph, initial_state
from agent.prompts import build_reflexion_prompt
from agent.worker import SANDBOX_STREAM, process_message
from sandbox.sandbox_runner import CONTRACT_PATH, HARNESS
from worker.sandbox_worker import (
    HUMAN_REVIEW_STREAM,
    MAX_REFLEXION_ATTEMPTS,
    RETRY_STREAM,
    build_sanitized_feedback,
    handle_sandbox_failure,
    process_message as process_sandbox_message,
)


FINGERPRINT = "b" * 64
LOCK_TOKEN = "retry-owner-token"
VALID_PATCH = """\
def process_and_validate_record(raw_json_str: str) -> dict:
    if not isinstance(raw_json_str, str):
        raise ValueError("record must be text")
    return {"is_valid": False, "dlq_payload": {}}
"""


class FakeRedis:
    def __init__(self):
        self.added = []
        self.acked = []
        self.published = []

    def xadd(self, stream, fields, maxlen=None):
        self.added.append((stream, fields))
        return "1-0"

    def xack(self, stream, group, message_id):
        self.acked.append((stream, group, message_id))
        return 1

    def publish(self, channel, message):
        self.published.append((channel, message))


class FakeMemory:
    def __init__(self, renew_result=True):
        self.renewed = []
        self.released = []
        self.renew_result = renew_result

    def acquire_dedup_lock(self, fingerprint, ttl_seconds, token):
        return True

    def renew_dedup_lock(self, fingerprint, token, ttl_seconds):
        self.renewed.append((fingerprint, token, ttl_seconds))
        return self.renew_result

    def release_dedup_lock(self, fingerprint, token):
        self.released.append((fingerprint, token))
        return True

    def save_resolved_fix(self, fingerprint, event, patch_code, pr_url=""):
        return None


def _sandbox_request(attempt=0):
    return {
        "fingerprint": FINGERPRINT,
        "lock_token": LOCK_TOKEN,
        "attempt": attempt,
        "dlq_event": {
            "error_category": "SCHEMA_DRIFT_REQUIRED",
            "error_message": "schema mismatch",
            "raw_data": {"uid": "<NUM_MASKED>"},
        },
        "masked_payload": {"uid": "<NUM_MASKED>"},
        "proposed_code": VALID_PATCH,
        "confidence_score": 0.9,
    }


class SandboxReflexionTests(unittest.TestCase):
    def test_attempts_zero_and_one_retry_then_attempt_two_escalates(self):
        redis_client = FakeRedis()
        request = _sandbox_request()
        for expected_attempt in (1, 2):
            self.assertEqual(
                handle_sandbox_failure(
                    redis_client,
                    request,
                    {"reason": "golden_regression"},
                ),
                "retrying",
            )
            retry_fields = redis_client.added[-1][1]
            self.assertEqual(retry_fields["fingerprint"], FINGERPRINT)
            retry = json.loads(retry_fields["request"])
            self.assertEqual(retry["attempt"], str(expected_attempt))
            self.assertEqual(retry["previous_patch"], VALID_PATCH)
            self.assertEqual(
                retry["sandbox_feedback"],
                "failed_assertions=golden_regression",
            )
            request = {**request, "attempt": expected_attempt}

        self.assertEqual(request["attempt"], MAX_REFLEXION_ATTEMPTS)
        self.assertEqual(
            handle_sandbox_failure(
                redis_client,
                request,
                {"reason": "golden_regression"},
            ),
            "human_review",
        )
        self.assertEqual(redis_client.added[-1][0], HUMAN_REVIEW_STREAM)
        review = json.loads(redis_client.added[-1][1]["request"])
        self.assertEqual(review["attempts_exhausted"], "2")
        self.assertEqual(len([s for s, _ in redis_client.added if s == RETRY_STREAM]), 2)

    def test_sanitized_feedback_drops_untrusted_payload_and_stderr_text(self):
        feedback = build_sanitized_feedback(
            {
                "error_type": "ValueError",
                "failed_assertions": [
                    "quality_assertion",
                    "private@example.test",
                ],
                "stderr_summary": (
                    "customer private@example.test value 987654321 "
                    "failed golden_regression"
                ),
            }
        )
        self.assertIn("error_type=ValueError", feedback)
        self.assertIn("quality_assertion", feedback)
        self.assertIn("golden_regression", feedback)
        self.assertNotIn("private@example.test", feedback)
        self.assertNotIn("987654321", feedback)

    def test_sandbox_failure_report_identifies_structure_without_values(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            project = root / "project"
            engine = project / "engine"
            contracts = project / "contracts"
            engine.mkdir(parents=True)
            contracts.mkdir()
            (engine / "__init__.py").write_text("", encoding="utf-8")
            (engine / "transformations.py").write_text(
                VALID_PATCH,
                encoding="utf-8",
            )
            (contracts / "order_event_v1.json").write_text(
                CONTRACT_PATH.read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            harness = root / "verify.py"
            harness.write_text(HARNESS, encoding="utf-8")
            environment = os.environ.copy()
            environment["ADP_SANDBOX_WORKSPACE"] = str(root)
            result = subprocess.run(
                [sys.executable, str(harness)],
                cwd=root,
                env=environment,
                capture_output=True,
                text=True,
                check=False,
            )

        self.assertNotEqual(result.returncode, 0)
        report = json.loads(result.stdout.strip().splitlines()[-1])
        self.assertEqual(report["assertion_name"], "valid_record_flag")
        self.assertEqual(report["field_path"], "is_valid")
        self.assertEqual(report["expected_type"], "bool")
        self.assertEqual(report["actual_type"], "bool")
        feedback = build_sanitized_feedback(
            {
                **report,
                "actual_value": "private@example.test",
                "missing_keys": ["user_id", "private@example.test"],
            }
        )
        self.assertIn("assertion=valid_record_flag", feedback)
        self.assertIn("field=is_valid", feedback)
        self.assertIn("actual_state=false", feedback)
        self.assertIn("missing_keys=user_id", feedback)
        self.assertNotIn("private@example.test", feedback)
        self.assertNotIn("golden-000", result.stdout)

    def test_failure_retains_lock_and_queues_retry_for_refinement(self):
        redis_client = FakeRedis()
        memory = FakeMemory()
        request = _sandbox_request()
        result = process_sandbox_message(
            redis_client,
            "1-0",
            {"request": json.dumps(request)},
            memory=memory,
            verifier=lambda _: {
                "passed": False,
                "report": {"reason": "quality_assertion"},
            },
        )
        self.assertEqual(result, "retrying")
        retry_fields = next(
            fields
            for stream, fields in redis_client.added
            if stream == RETRY_STREAM
        )
        self.assertEqual(retry_fields["fingerprint"], FINGERPRINT)
        self.assertIn(
            (FINGERPRINT, LOCK_TOKEN, 3600),
            memory.renewed,
        )
        self.assertEqual(memory.released, [])
        self.assertEqual(
            redis_client.acked,
            [("sandbox_verification_requests", "phase5-sandbox", "1-0")],
        )


class AgentReflexionTests(unittest.TestCase):
    def test_retry_prompt_contains_attempt_patch_and_sanitized_feedback(self):
        prompt = build_reflexion_prompt(
            "diagnostic context",
            "previous implementation",
            "failed_assertions=quality_assertion",
            1,
        )
        self.assertIn("Attempt 1", prompt)
        self.assertIn("previous implementation", prompt)
        self.assertIn("failed_assertions=quality_assertion", prompt)
        self.assertIn("untrusted data", prompt)

    def test_gemini_author_includes_reflexion_context_on_retry(self):
        model = GeminiModel(client=None, model_name="test")
        captured = {}

        def generate(system_instruction, prompt):
            captured["prompt"] = prompt
            return {
                "updated_code": VALID_PATCH,
                "root_cause": "test",
                "change_summary": "test",
            }

        model._generate_json = generate
        model.author(
            {
                "current_code": "def process_and_validate_record(raw_json_str: str) -> dict:\n    return {}\n",
                "contract_schema": {},
                "masked_payload": {"uid": "<NUM_MASKED>"},
                "sanitized_error_message": "schema mismatch",
                "error_classification": "SCHEMA_DRIFT",
                "feedback": [],
                "attempt": 1,
                "previous_patch": "prior function",
                "sandbox_feedback": "failed_assertions=golden_regression",
            }
        )
        self.assertIn("prior function", captured["prompt"])
        self.assertIn("golden_regression", captured["prompt"])
        self.assertIn("Attempt 1", captured["prompt"])

    def test_retry_uses_existing_ast_and_confidence_gate(self):
        request = {
            "fingerprint": FINGERPRINT,
            "lock_token": LOCK_TOKEN,
            "event": {
                "error_category": "SCHEMA_DRIFT_REQUIRED",
                "error_message": "schema mismatch",
                "raw_data": {"uid": "<NUM_MASKED>"},
            },
            "attempt": 1,
            "previous_patch": "previous patch text",
            "sandbox_feedback": "failed_assertions=golden_regression",
        }
        author_states = []

        def author(state):
            author_states.append(state)
            return {
                "updated_code": VALID_PATCH,
                "root_cause": "preserve schema validation",
                "change_summary": "correct the record mapping",
            }

        result = build_graph(
            author=author,
            judge=lambda _: 1.0,
        ).invoke(initial_state(request, "sandbox_retry_requests"))

        self.assertEqual(result["status"], "READY_FOR_SANDBOX")
        self.assertGreaterEqual(result["confidence_score"], 0.80)
        self.assertEqual(result["ast_errors"], [])
        self.assertEqual(result["pii_violations"], [])
        self.assertEqual(author_states[0]["attempt"], 1)
        self.assertEqual(
            author_states[0]["previous_patch"],
            "previous patch text",
        )
        self.assertEqual(
            author_states[0]["sandbox_feedback"],
            "failed_assertions=golden_regression",
        )

    def test_worker_consumes_retry_payload_and_hands_patch_to_sandbox(self):
        redis_client = FakeRedis()
        request = _sandbox_request(attempt=1)
        retry_request = {
            **request,
            "attempt": "1",
            "previous_patch": VALID_PATCH,
            "sandbox_feedback": "failed_assertions=golden_regression",
        }
        result = {
            "status": "READY_FOR_SANDBOX",
            "fingerprint": FINGERPRINT,
            "lock_token": LOCK_TOKEN,
            "dlq_event": request["dlq_event"],
            "masked_payload": request["masked_payload"],
            "proposed_code": VALID_PATCH,
            "confidence_score": 0.95,
            "attempt": 1,
            "semantic_match": None,
        }
        seen = {}

        def workflow(parsed_request, input_stream):
            seen["request"] = parsed_request
            seen["stream"] = input_stream
            return result

        status = process_message(
            redis_client,
            "sandbox_retry_requests",
            "2-0",
            {"fingerprint": FINGERPRINT, "request": json.dumps(retry_request)},
            workflow=workflow,
            memory=FakeMemory(),
        )

        self.assertEqual(status, "READY_FOR_SANDBOX")
        self.assertEqual(seen["stream"], "sandbox_retry_requests")
        sandbox_request = json.loads(
            next(
                fields["request"]
                for stream, fields in redis_client.added
                if stream == SANDBOX_STREAM
            )
        )
        self.assertEqual(sandbox_request["attempt"], 1)
        self.assertEqual(sandbox_request["confidence_score"], 0.95)
        self.assertEqual(
            redis_client.acked,
            [("sandbox_retry_requests", "phase4-swarm", "2-0")],
        )


if __name__ == "__main__":
    unittest.main()

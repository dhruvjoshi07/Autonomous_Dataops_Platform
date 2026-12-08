import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from agent.ast_validator import validate_replacement
from agent.graph import build_graph, initial_state
from engine.memory import DataOpsMemory
from engine.rollback_api import rollback_to_snapshot
from gitops import pr_manager
from gitops.pr_manager import create_pull_request
from sandbox.sandbox_runner import (
    CONTRACT_PATH,
    HARNESS,
    TRANSFORMATIONS_PATH,
    run_verification,
)
from worker.replay_worker import replay_fingerprint
from worker.sandbox_worker import process_message


TARGET_PATCH = """\
def process_and_validate_record(raw_json_str: str) -> dict:
    if not isinstance(raw_json_str, str):
        raise ValueError("record must be text")
    return {"is_valid": False, "dlq_payload": {}}
"""

FINGERPRINT = "a" * 64


class FakeRedis:
    def __init__(self):
        self.added = []
        self.acked = []
        self.published = []
        self.markers = {}

    def xadd(self, stream, fields, maxlen=None):
        self.added.append((stream, fields))
        return "1-0"

    def xack(self, stream, group, message_id):
        self.acked.append((stream, group, message_id))
        return 1

    def publish(self, channel, message):
        self.published.append((channel, message))

    def xgroup_create(self, stream, group, id, mkstream):
        return True

    def xrange(self, stream, min, max):
        return []

    def xlen(self, stream):
        return 0

    def get(self, key):
        return self.markers.get(key)

    def set(self, key, value, nx=False, ex=None):
        if nx and key in self.markers:
            return False
        self.markers[key] = value
        return True

    def xautoclaim(
        self,
        stream,
        group,
        consumer,
        min_idle_time,
        start_id,
        count,
    ):
        return ["0-0", [], []]

    def xreadgroup(self, group, consumer, streams, count, block):
        stream = next(iter(streams))
        event = {
            "event_id": "event-0001",
            "order_id": 1,
            "user_id": 7,
            "amount": 12.5,
            "currency": "USD",
            "status": "PAID",
            "event_ts": "2026-01-01T00:00:00Z",
        }
        return [(stream, [("1-0", {"event": json.dumps({"raw_data": event})})])]


class FakeMemory:
    def __init__(self):
        self.released = []
        self.saved = []

    def acquire_dedup_lock(self, fingerprint, ttl_seconds, token):
        return True

    def renew_dedup_lock(self, fingerprint, token, ttl_seconds):
        return True

    def release_dedup_lock(self, fingerprint, token):
        self.released.append((fingerprint, token))
        return True

    def save_resolved_fix(self, fingerprint, event, patch_code, pr_url=""):
        self.saved.append((fingerprint, event, patch_code, pr_url))


class AstHardeningTests(unittest.TestCase):
    def validate(self, code, protected=()):
        return validate_replacement(
            "def transform(raw_dict):\n    return raw_dict\n",
            code,
            "transform",
            protected_globals=protected,
        )

    def test_dunder_dynamic_lookup_and_import_escape_paths_are_rejected(self):
        patches = [
            "def transform(raw_dict):\n    return raw_dict.__class__\n",
            "def transform(raw_dict):\n    return getattr(raw_dict, 'x')\n",
            "import importlib\ndef transform(raw_dict):\n    return raw_dict\n",
            "import ctypes\ndef transform(raw_dict):\n    return raw_dict\n",
        ]
        for patch in patches:
            with self.subTest(patch=patch):
                errors, _, _ = self.validate(patch)
                self.assertTrue(errors)

    def test_global_schema_mutations_are_rejected(self):
        patches = [
            "def transform(raw_dict):\n"
            "    global ORDER_SCHEMA\n"
            "    ORDER_SCHEMA = {}\n"
            "    return raw_dict\n",
            "def transform(raw_dict):\n"
            "    ORDER_SCHEMA['required'] = []\n"
            "    return raw_dict\n",
            "def transform(raw_dict):\n"
            "    ORDER_SCHEMA.update({'required': []})\n"
            "    return raw_dict\n",
            "def transform(raw_dict):\n"
            "    ORDER_SCHEMA['required'].append('private')\n"
            "    return raw_dict\n",
            "def transform(raw_dict):\n"
            "    schema = ORDER_SCHEMA\n"
            "    schema.update({'required': []})\n"
            "    return raw_dict\n",
        ]
        for patch in patches:
            with self.subTest(patch=patch):
                errors, _, _ = self.validate(
                    patch,
                    protected={"ORDER_SCHEMA"},
                )
                self.assertTrue(errors)


class LockRenewalTests(unittest.TestCase):
    def test_renewal_uses_owner_token_and_millisecond_ttl(self):
        class LockRedis:
            def __init__(self):
                self.args = None

            def eval(self, script, key_count, key, token, ttl_ms):
                self.args = (script, key_count, key, token, ttl_ms)
                return 1

        redis_client = LockRedis()
        memory = DataOpsMemory(redis_client=redis_client)
        self.assertTrue(
            memory.renew_dedup_lock(
                FINGERPRINT,
                "owner-token",
                ttl_seconds=120,
            )
        )
        self.assertEqual(redis_client.args[2:], (
            f"lock:fp:{FINGERPRINT}",
            "owner-token",
            120_000,
        ))


class TelemetryTests(unittest.TestCase):
    def test_graph_emits_sanitized_structured_event_per_node(self):
        events = []
        message = {
            "fingerprint": FINGERPRINT,
            "lock_token": "owner-token",
            "event": {
                "error_category": "SCHEMA_DRIFT_REQUIRED",
                "error_message": "bad private@example.test",
                "raw_data": {"email": "private@example.test"},
            },
        }
        graph = build_graph(
            author=lambda state: {
                "updated_code": TARGET_PATCH,
                "root_cause": "masked input",
                "change_summary": "validate the record",
            },
            judge=lambda state: 0.99,
            telemetry=events.append,
        )
        result = graph.invoke(initial_state(message, "diagnostic_requests"))
        self.assertEqual(result["status"], "READY_FOR_SANDBOX")
        self.assertEqual(
            {event["node"] for event in events},
            {"triage", "author", "auditor", "judge"},
        )
        self.assertTrue(all("latency_ms" in event for event in events))
        self.assertTrue(all("token_usage" in event for event in events))
        self.assertNotIn("private@example.test", json.dumps(events))


class FakeContainer:
    def __init__(self, timeout=False, files=None):
        self.timeout = timeout
        self.files = files or []
        self.removed = False
        self.killed = False

    def wait(self, timeout):
        if self.timeout:
            from requests.exceptions import ReadTimeout

            raise ReadTimeout("test timeout")
        return {"StatusCode": 0}

    def logs(self, stdout, stderr):
        return b'{"ok": true, "golden_passed": 50}\n'

    def kill(self):
        self.killed = True

    def remove(self, force):
        self.removed = force


class FakeContainers:
    def __init__(self, container):
        self.container = container
        self.options = None

    def run(self, **options):
        self.options = options
        mount = next(iter(options["volumes"]))
        self.container.files = [
            path.read_text(encoding="utf-8")
            for path in Path(mount).iterdir()
            if path.is_file()
        ]
        return self.container


class FakeDocker:
    def __init__(self, container):
        self.containers = FakeContainers(container)


class SandboxTests(unittest.TestCase):
    def test_harness_passes_fifty_golden_records_against_current_transform(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            workspace = Path(temp_dir)
            project = workspace / "project"
            engine_dir = project / "engine"
            contract_dir = project / "contracts"
            engine_dir.mkdir(parents=True)
            contract_dir.mkdir(parents=True)
            (engine_dir / "__init__.py").write_text("", encoding="utf-8")
            (engine_dir / "transformations.py").write_text(
                TRANSFORMATIONS_PATH.read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            (contract_dir / "order_event_v1.json").write_text(
                CONTRACT_PATH.read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            harness = workspace / "verify.py"
            harness.write_text(HARNESS, encoding="utf-8")
            environment = os.environ.copy()
            environment["ADP_SANDBOX_WORKSPACE"] = str(workspace)
            result = subprocess.run(
                [sys.executable, str(harness)],
                cwd=workspace,
                env=environment,
                capture_output=True,
                text=True,
                check=False,
            )
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        report = json.loads(result.stdout.strip().splitlines()[-1])
        self.assertEqual(report["golden_passed"], 50)
        self.assertEqual(report["golden_total"], 50)
        self.assertEqual(report["quality_assertions"], "passed")

    def test_sandbox_isolated_and_never_receives_original_payload(self):
        container = FakeContainer()
        docker_client = FakeDocker(container)
        request = {
            "proposed_code": TARGET_PATCH,
            "masked_payload": {"email": "<PII_MASKED>"},
            "dlq_event": {"raw_data": {"email": "private@example.test"}},
        }
        result = run_verification(
            request,
            image="python-sandbox@sha256:" + "1" * 64,
            docker_client=docker_client,
        )
        options = docker_client.containers.options
        self.assertTrue(result["passed"])
        self.assertTrue(options["network_disabled"])
        self.assertTrue(options["read_only"])
        self.assertEqual(options["cap_drop"], ["ALL"])
        self.assertEqual(options["pids_limit"], 64)
        self.assertTrue(container.removed)
        self.assertNotIn(
            "private@example.test",
            "\n".join(container.files),
        )

    def test_sandbox_timeout_kills_and_removes_container(self):
        container = FakeContainer(timeout=True)
        result = run_verification(
            {"proposed_code": TARGET_PATCH},
            image="python-sandbox@sha256:" + "1" * 64,
            docker_client=FakeDocker(container),
        )
        self.assertFalse(result["passed"])
        self.assertTrue(container.killed)
        self.assertTrue(container.removed)

    def test_sandbox_rejects_mutable_image_tags(self):
        with self.assertRaisesRegex(ValueError, "immutable"):
            run_verification(
                {"proposed_code": TARGET_PATCH},
                image="python:3.11-slim",
                docker_client=FakeDocker(FakeContainer()),
            )


class GitOpsTests(unittest.TestCase):
    def test_offline_artifact_is_idempotently_named_and_sanitized(self):
        request = {
            "fingerprint": FINGERPRINT,
            "proposed_code": TARGET_PATCH,
            "root_cause": "sanitized cause",
            "confidence_score": 0.94,
        }
        verification = {
            "passed": True,
            "report": {
                "quality_assertions": "passed",
                "golden_passed": 50,
                "sample_test": "unavailable_masked_only",
            },
        }
        with tempfile.TemporaryDirectory() as output:
            result = create_pull_request(
                request,
                verification,
                artifact_dir=output,
            )
            again = create_pull_request(
                request,
                verification,
                artifact_dir=output,
            )
            self.assertEqual(result["status"], "LOCAL_ARTIFACT")
            self.assertEqual(result["artifact_path"], again["artifact_path"])
            content = Path(result["artifact_path"]).read_text(encoding="utf-8")
            self.assertIn("masked-only", content)
            self.assertNotIn("private@example.test", content)

    def test_live_mode_opens_and_then_updates_one_idempotent_pr(self):
        source = pr_manager.TRANSFORMATIONS_PATH.read_text(encoding="utf-8")

        class FakeGitHubClient:
            existing_pr = False

            def __init__(self, token, api_url):
                self.calls = []

            def request(self, method, path, body=None):
                self.calls.append((method, path, body))
                if path == "/repos/acme/dataops":
                    return {"default_branch": "main"}
                if "/pulls?state=open" in path:
                    return (
                        [{"number": 7, "html_url": "https://example.test/pr/7"}]
                        if self.existing_pr
                        else []
                    )
                if path.endswith("/git/ref/heads/main"):
                    return {"object": {"sha": "base-sha"}}
                if "/git/ref/heads/fix/auto-heal-" in path:
                    return {"object": {"sha": "branch-sha"}} if self.existing_pr else None
                if "/contents/engine/transformations.py?ref=" in path:
                    import base64

                    return {
                        "content": base64.b64encode(
                            source.encode("utf-8")
                        ).decode("ascii"),
                        "sha": "file-sha",
                    }
                if method == "POST" and path.endswith("/pulls"):
                    return {
                        "number": 8,
                        "html_url": "https://example.test/pr/8",
                    }
                if method == "PATCH" and "/pulls/7" in path:
                    return {
                        "number": 7,
                        "html_url": "https://example.test/pr/7",
                    }
                return {}

        request = {
            "fingerprint": FINGERPRINT,
            "proposed_code": TARGET_PATCH,
            "root_cause": "sanitized cause",
            "confidence_score": 0.94,
        }
        verification = {"passed": True, "report": {"quality_assertions": "passed"}}
        with patch.object(pr_manager, "GitHubClient", FakeGitHubClient):
            opened = create_pull_request(
                request,
                verification,
                github_token="test-token",
                github_repo="acme/dataops",
            )
            FakeGitHubClient.existing_pr = True
            updated = create_pull_request(
                request,
                verification,
                github_token="test-token",
                github_repo="acme/dataops",
            )
        self.assertEqual(opened["status"], "PR_OPENED")
        self.assertEqual(updated["status"], "PR_UPDATED")
        self.assertTrue(updated["pr_url"].endswith("/pr/7"))


class FakeFrame:
    def createOrReplaceTempView(self, name):
        self.name = name


class FakeCatalog:
    def dropTempView(self, name):
        self.dropped = name


class FakeSpark:
    def __init__(self):
        self.catalog = FakeCatalog()
        self.queries = []

    def createDataFrame(self, records, schema):
        self.records = records
        self.schema = schema
        return FakeFrame()

    def sql(self, query):
        self.queries.append(query)
        return FakeFrame()


class ReplayTests(unittest.TestCase):
    def test_targeted_replay_merges_then_acknowledges_only_matching_stream(self):
        redis_client = FakeRedis()
        memory = FakeMemory()
        spark = FakeSpark()
        count = replay_fingerprint(
            redis_client,
            FINGERPRINT,
            spark=spark,
            memory=memory,
        )
        self.assertEqual(count, 1)
        self.assertTrue(
            any(
                "MERGE INTO lakehouse.sales.stream_orders" in query
                for query in spark.queries
            )
        )
        self.assertEqual(
            redis_client.acked,
            [(f"pending_replay:{FINGERPRINT}", "phase5-replay", "1-0")],
        )
        self.assertEqual(memory.released[0][0], FINGERPRINT)
        self.assertEqual(len(memory.released[0][1]), 32)


class RollbackTests(unittest.TestCase):
    def test_rollback_tags_current_snapshot_and_validates_target(self):
        class Row(dict):
            pass

        class SnapshotFrame:
            def collect(self):
                return [
                    Row(
                        snapshot_id=20,
                        committed_at="now",
                        operation="append",
                        summary={},
                    ),
                    Row(
                        snapshot_id=10,
                        committed_at="earlier",
                        operation="append",
                        summary={},
                    ),
                ]

        class RollbackSpark:
            def __init__(self):
                self.queries = []

            def sql(self, query):
                self.queries.append(query)
                return SnapshotFrame()

        spark = RollbackSpark()
        result = rollback_to_snapshot(spark, 10)
        self.assertEqual(result["previous_snapshot_id"], 20)
        self.assertIn("CREATE TAG pre_rollback_", spark.queries[1])
        self.assertIn("rollback_to_snapshot", spark.queries[2])
        with self.assertRaisesRegex(ValueError, "three-part"):
            rollback_to_snapshot(spark, 10, "lakehouse.sales.orders; DROP TABLE x")


class SandboxWorkerTests(unittest.TestCase):
    def test_successful_verification_saves_memory_and_opens_local_pr_artifact(self):
        redis_client = FakeRedis()
        memory = FakeMemory()
        request = {
            "fingerprint": FINGERPRINT,
            "lock_token": "owner-token",
            "proposed_code": TARGET_PATCH,
            "dlq_event": {
                "error_category": "SCHEMA_DRIFT_REQUIRED",
                "raw_data": {"email": "<PII_MASKED>"},
            },
            "masked_payload": {"email": "<PII_MASKED>"},
            "confidence_score": 0.9,
        }
        status = process_message(
            redis_client,
            "1-0",
            {"request": json.dumps(request)},
            memory=memory,
            verifier=lambda request: {
                "passed": True,
                "report": {"quality_assertions": "passed"},
            },
            gitops=lambda request, report: {
                "status": "LOCAL_ARTIFACT",
                "pr_url": "",
            },
        )
        self.assertEqual(status, "LOCAL_ARTIFACT")
        self.assertEqual(len(memory.saved), 1)
        self.assertEqual(redis_client.acked[0][0], "sandbox_verification_requests")


if __name__ == "__main__":
    unittest.main()

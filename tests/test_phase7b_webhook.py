import hashlib
import hmac
import json
import threading
import unittest
from unittest.mock import MagicMock, patch
from urllib.request import Request, urlopen

from command_center.server import (
    AUTO_REPLAY_STREAM,
    TELEMETRY_KEY,
    create_server,
    handle_github_webhook,
)
from engine.memory import DataOpsMemory
from worker.auto_replay_listener import (
    CONSUMER_GROUP,
    INPUT_STREAM,
    process_message,
    resolve_fingerprint,
)


SECRET = "test-webhook-secret"
FINGERPRINT = "a" * 64


class FakeRedis:
    def __init__(self):
        self.streams = {}
        self.published = []
        self.acked = []
        self.keys = []

    def ping(self):
        return True

    def xadd(self, stream, fields, maxlen=None):
        entries = self.streams.setdefault(stream, [])
        message_id = f"{len(entries) + 1}-0"
        entries.append((message_id, dict(fields)))
        return message_id

    def publish(self, channel, message):
        self.published.append((channel, message))

    def xack(self, stream, group, message_id):
        self.acked.append((stream, group, message_id))
        return 1

    def scan_iter(self, match):
        prefix = match[:-1] if match.endswith("*") else match
        return (key for key in self.keys if key.startswith(prefix))

    def xlen(self, stream):
        return len(self.streams.get(stream, []))

    def exists(self, stream):
        return stream in self.streams

    def xinfo_groups(self, stream):
        return []

    def xrevrange(self, stream, max, min, count):
        return list(reversed(self.streams.get(stream, [])))[:count]


class FakeMemory:
    def __init__(self, fingerprints=None):
        self.fingerprints = fingerprints or []

    def find_fingerprints_by_prefix(self, prefix):
        return [
            fingerprint
            for fingerprint in self.fingerprints
            if fingerprint.startswith(prefix)
        ]


def _payload(
    action="closed",
    merged=True,
    branch="fix/auto-heal-" + "a" * 8,
):
    return {
        "action": action,
        "number": 17,
        "pull_request": {
            "number": 17,
            "merged": merged,
            "head": {"ref": branch},
        },
    }


def _signed_headers(payload, event="pull_request"):
    body = json.dumps(payload).encode("utf-8")
    signature = hmac.new(SECRET.encode("utf-8"), body, hashlib.sha256).hexdigest()
    return body, {
        "X-GitHub-Event": event,
        "X-Hub-Signature-256": "sha256=" + signature,
        "X-GitHub-Delivery": "delivery-123",
    }


class GitHubWebhookTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()

    def test_missing_and_invalid_signatures_are_rejected(self):
        body, headers = _signed_headers(_payload())
        for supplied in ({}, {**headers, "X-Hub-Signature-256": "sha256=bad"}):
            with self.subTest(supplied=supplied):
                status, response = handle_github_webhook(
                    body,
                    supplied,
                    self.redis,
                    secret=SECRET,
                )
                self.assertEqual(status, 401)
                self.assertEqual(response["error"], "invalid_signature")
        self.assertNotIn(AUTO_REPLAY_STREAM, self.redis.streams)

    def test_non_pull_request_unmerged_and_non_autoheal_branches_are_ignored(self):
        cases = [
            (_payload(), "push", "non_pr_event"),
            (_payload(merged=False), "pull_request", "pr_not_merged"),
            (
                _payload(branch="feature/manual-fix"),
                "pull_request",
                "not_auto_heal_branch",
            ),
        ]
        for payload, event, reason in cases:
            with self.subTest(event=event, reason=reason):
                body, headers = _signed_headers(payload, event=event)
                status, response = handle_github_webhook(
                    body,
                    headers,
                    self.redis,
                    secret=SECRET,
                )
                self.assertEqual(status, 200)
                self.assertEqual(response["reason"], reason)
        self.assertNotIn(AUTO_REPLAY_STREAM, self.redis.streams)

    def test_valid_merged_autoheal_pr_queues_replay_and_telemetry(self):
        body, headers = _signed_headers(_payload())
        status, response = handle_github_webhook(
            body,
            headers,
            self.redis,
            secret=SECRET,
        )
        self.assertEqual(status, 202)
        self.assertEqual(response["status"], "queued")
        self.assertEqual(response["fingerprint_prefix"], "a" * 8)
        queued = self.redis.streams[AUTO_REPLAY_STREAM][0][1]
        self.assertEqual(queued["fingerprint_prefix"], "a" * 8)
        self.assertEqual(queued["pr_number"], "17")
        self.assertEqual(queued["delivery_id"], "delivery-123")
        event = json.loads(self.redis.streams[TELEMETRY_KEY][0][1]["data"])
        self.assertEqual(event["stage"], "auto_replay_queued")

    def test_signed_merge_flows_from_queued_to_completed_telemetry(self):
        body, headers = _signed_headers(_payload())
        status, _ = handle_github_webhook(
            body,
            headers,
            self.redis,
            secret=SECRET,
        )
        self.assertEqual(status, 202)
        queued_id, queued_fields = self.redis.streams[AUTO_REPLAY_STREAM][0]
        result = process_message(
            self.redis,
            queued_id,
            queued_fields,
            memory=FakeMemory([FINGERPRINT]),
            replayer=lambda redis_client, fingerprint, memory: 2,
        )
        self.assertEqual(result, "completed")
        stages = [
            json.loads(fields["data"])["stage"]
            for _, fields in self.redis.streams[TELEMETRY_KEY]
        ]
        self.assertEqual(
            stages,
            ["auto_replay_queued", "auto_replay_completed"],
        )

    def test_http_route_accepts_signed_pull_request(self):
        body, headers = _signed_headers(_payload())
        server = create_server(
            host="127.0.0.1",
            port=0,
            redis_client=self.redis,
            webhook_secret=SECRET,
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            request = Request(
                f"http://127.0.0.1:{server.server_address[1]}/webhooks/github",
                data=body,
                headers=headers,
                method="POST",
            )
            with urlopen(request, timeout=3) as response:
                self.assertEqual(response.status, 202)
                self.assertEqual(
                    json.loads(response.read())["status"],
                    "queued",
                )
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


class AutoReplayListenerTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.memory = FakeMemory([FINGERPRINT])

    def test_prefix_resolves_unique_database_or_pending_replay_match(self):
        self.redis.keys = [f"pending_replay:{FINGERPRINT}"]
        self.assertEqual(
            resolve_fingerprint(self.redis, "a" * 8, self.memory),
            FINGERPRINT,
        )

    def test_ambiguous_prefix_is_rejected(self):
        other = "a" * 8 + "b" * 56
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            resolve_fingerprint(
                self.redis,
                "a" * 8,
                FakeMemory([FINGERPRINT, other]),
            )

    def test_replay_emits_completion_telemetry_and_acknowledges_message(self):
        def replay(redis_client, fingerprint, memory):
            self.assertEqual(fingerprint, FINGERPRINT)
            return 3

        result = process_message(
            self.redis,
            "7-0",
            {"fingerprint_prefix": "a" * 8, "pr_number": "17"},
            memory=self.memory,
            replayer=replay,
        )
        self.assertEqual(result, "completed")
        self.assertEqual(
            self.redis.acked,
            [(INPUT_STREAM, CONSUMER_GROUP, "7-0")],
        )
        event = json.loads(self.redis.streams[TELEMETRY_KEY][0][1]["data"])
        self.assertEqual(event["stage"], "auto_replay_completed")
        self.assertEqual(event["records_replayed"], 3)

    def test_replay_failure_emits_telemetry_and_leaves_message_pending(self):
        def fail_replay(*args, **kwargs):
            raise RuntimeError("spark unavailable")

        with self.assertRaisesRegex(RuntimeError, "spark unavailable"):
            process_message(
                self.redis,
                "8-0",
                {"fingerprint_prefix": "a" * 8, "pr_number": "17"},
                memory=self.memory,
                replayer=fail_replay,
            )
        event = json.loads(self.redis.streams[TELEMETRY_KEY][0][1]["data"])
        self.assertEqual(event["stage"], "auto_replay_failed")
        self.assertEqual(event["error_type"], "RuntimeError")
        self.assertEqual(self.redis.acked, [])

    def test_database_prefix_lookup_uses_validated_prefix(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchall.return_value = [(FINGERPRINT,)]
        with patch("engine.memory.psycopg2.connect", return_value=connection) as connect:
            memory = DataOpsMemory(redis_client=self.redis, database_url="postgresql://test")
            self.assertEqual(
                memory.find_fingerprints_by_prefix("a" * 8),
                [FINGERPRINT],
            )
        connect.assert_called_once_with(
            "postgresql://test",
            connect_timeout=3,
        )
        with self.assertRaisesRegex(ValueError, "prefix"):
            memory.find_fingerprints_by_prefix("not-a-hash")


if __name__ == "__main__":
    unittest.main()

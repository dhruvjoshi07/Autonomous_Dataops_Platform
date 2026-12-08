import json
import threading
import unittest
from urllib.request import urlopen

from command_center.server import (
    CommandCenterService,
    TELEMETRY_KEY,
    create_server,
)


class FakeRedis:
    def __init__(self):
        self.streams = {
            TELEMETRY_KEY: [
                (
                    "1-0",
                    {
                        "data": json.dumps(
                            {
                                "fingerprint": "a" * 64,
                                "node": "auditor",
                                "status": "AUDITED",
                                "success": True,
                                "latency_ms": 3.2,
                            }
                        )
                    },
                )
            ]
        }
        self.groups = {
            "diagnostic_requests": [
                {
                    "name": "phase4-swarm",
                    "consumers": 1,
                    "pending": 2,
                    "last-delivered-id": "10-0",
                }
            ]
        }

    def ping(self):
        return True

    def xlen(self, stream):
        return len(self.streams.get(stream, []))

    def exists(self, stream):
        return stream in self.streams or stream in self.groups

    def xinfo_groups(self, stream):
        return self.groups.get(stream, [])

    def xrevrange(self, stream, max, min, count):
        return list(reversed(self.streams.get(stream, [])))[:count]


class CommandCenterTests(unittest.TestCase):
    def setUp(self):
        self.redis = FakeRedis()
        self.service = CommandCenterService(self.redis)
        self.service._memory_status = lambda: {
            "status": "ready",
            "resolved_fixes": 4,
        }

    def test_health_and_overview_report_queue_and_database_state(self):
        self.assertEqual(self.service.health()["status"], "ok")
        overview = self.service.overview()
        self.assertEqual(overview["streams"]["diagnostic_requests"]["length"], 0)
        self.assertEqual(
            overview["streams"]["diagnostic_requests"]["groups"][0]["pending"],
            2,
        )
        self.assertEqual(overview["database"]["resolved_fixes"], 4)
        self.assertEqual(overview["telemetry_events"], 1)

    def test_recent_events_only_returns_structured_telemetry(self):
        events = self.service.recent_events()
        self.assertEqual(events[0]["node"], "auditor")
        self.assertEqual(events[0]["id"], "1-0")
        with self.assertRaisesRegex(ValueError, "limit"):
            self.service.recent_events(501)

    def test_http_dashboard_and_json_routes_serve_local_command_center(self):
        server = create_server(host="127.0.0.1", port=0, redis_client=self.redis)
        server.service._memory_status = self.service._memory_status
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base_url = f"http://127.0.0.1:{server.server_address[1]}"
            with urlopen(f"{base_url}/api/health", timeout=3) as response:
                self.assertEqual(json.loads(response.read())["status"], "ok")
            with urlopen(f"{base_url}/api/overview", timeout=3) as response:
                self.assertEqual(
                    json.loads(response.read())["database"]["resolved_fixes"],
                    4,
                )
            with urlopen(base_url, timeout=3) as response:
                self.assertIn(
                    b"Autonomous DataOps Command Center",
                    response.read(),
                )
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()

import hashlib
import hmac
import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

from dotenv import load_dotenv
from redis.exceptions import RedisError


ROOT_DIR = Path(__file__).resolve().parents[1]
DASHBOARD_PATH = ROOT_DIR / "command_center" / "dashboard.html"
TELEMETRY_KEY = "telemetry:agent_events"
AUTO_REPLAY_STREAM = "auto_replay_requests"
WEBHOOK_BODY_LIMIT = 1024 * 1024
AUTO_HEAL_BRANCH = re.compile(r"^fix/auto-heal-([a-f0-9]{8,64})$")
STREAMS = (
    "diagnostic_requests",
    "patch_reuse_requests",
    "sandbox_verification_requests",
    "human_review_required",
    "pending_replay",
    AUTO_REPLAY_STREAM,
)
GROUPS = {
    "diagnostic_requests": "phase4-swarm",
    "patch_reuse_requests": "phase4-swarm",
    "sandbox_verification_requests": "phase5-sandbox",
    "pending_replay": "phase5-replay",
    AUTO_REPLAY_STREAM: "phase7-auto-replay",
}


def _header(headers, name):
    target = name.lower()
    return next(
        (
            value
            for key, value in headers.items()
            if key.lower() == target
        ),
        "",
    )


def handle_github_webhook(raw_body, headers, redis_client, secret=None):
    secret = (
        os.getenv("GITHUB_WEBHOOK_SECRET", "")
        if secret is None
        else secret
    )
    signature = _header(headers, "X-Hub-Signature-256")
    if not secret or not signature.startswith("sha256="):
        return 401, {"error": "invalid_signature"}
    expected = "sha256=" + hmac.new(
        secret.encode("utf-8"),
        raw_body,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(expected, signature):
        return 401, {"error": "invalid_signature"}

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return 400, {"error": "invalid_json"}
    if not isinstance(payload, dict):
        return 400, {"error": "invalid_payload"}

    if _header(headers, "X-GitHub-Event") != "pull_request":
        return 200, {"status": "ignored", "reason": "non_pr_event"}
    pull_request = payload.get("pull_request")
    if not isinstance(pull_request, dict):
        return 400, {"error": "invalid_pull_request"}
    if (
        payload.get("action") != "closed"
        or pull_request.get("merged") is not True
    ):
        return 200, {"status": "ignored", "reason": "pr_not_merged"}

    head = pull_request.get("head")
    branch = head.get("ref") if isinstance(head, dict) else None
    match = (
        AUTO_HEAL_BRANCH.fullmatch(branch)
        if isinstance(branch, str)
        else None
    )
    if match is None:
        return 200, {"status": "ignored", "reason": "not_auto_heal_branch"}

    fingerprint_prefix = match.group(1)
    pr_number = pull_request.get("number", payload.get("number", ""))
    if isinstance(pr_number, bool) or not isinstance(pr_number, (int, str)):
        return 400, {"error": "invalid_pull_request_number"}
    delivery_id = _header(headers, "X-GitHub-Delivery")
    redis_client.xadd(
        AUTO_REPLAY_STREAM,
        {
            "fingerprint_prefix": fingerprint_prefix,
            "pr_number": str(pr_number),
            "branch": branch,
            "delivery_id": delivery_id,
        },
    )
    event = {
        "stage": "auto_replay_queued",
        "status": "queued",
        "fingerprint": fingerprint_prefix,
        "pr_number": pr_number,
    }
    serialized = json.dumps(event, sort_keys=True)
    redis_client.xadd(TELEMETRY_KEY, {"data": serialized}, maxlen=1000)
    redis_client.publish(TELEMETRY_KEY, serialized)
    return 202, {
        "status": "queued",
        "fingerprint_prefix": fingerprint_prefix,
    }


class CommandCenterService:
    def __init__(self, redis_client, database_url=None, webhook_secret=None):
        self.redis_client = redis_client
        self.database_url = database_url or os.getenv(
            "CONTROL_DATABASE_URL",
            "postgresql://admin:password@127.0.0.1:15432/dataops",
        )
        self.webhook_secret = (
            os.getenv("GITHUB_WEBHOOK_SECRET", "")
            if webhook_secret is None
            else webhook_secret
        )

    def health(self):
        self.redis_client.ping()
        return {
            "status": "ok",
            "redis": "ready",
            "timestamp": time.time(),
        }

    def overview(self):
        streams = {}
        for stream in STREAMS:
            length = int(self.redis_client.xlen(stream))
            groups = []
            if self.redis_client.exists(stream):
                for group in self.redis_client.xinfo_groups(stream):
                    groups.append(
                        {
                            "name": group["name"],
                            "consumers": int(group["consumers"]),
                            "pending": int(group["pending"]),
                            "last_delivered_id": group["last-delivered-id"],
                        }
                    )
            streams[stream] = {"length": length, "groups": groups}
        return {
            "status": "ok",
            "streams": streams,
            "telemetry_events": int(self.redis_client.xlen(TELEMETRY_KEY)),
            "database": self._memory_status(),
            "timestamp": time.time(),
        }

    def _memory_status(self):
        import psycopg2

        connection = psycopg2.connect(self.database_url, connect_timeout=3)
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT count(*) FROM error_memory")
                return {"status": "ready", "resolved_fixes": int(cursor.fetchone()[0])}
        except psycopg2.Error as exc:
            raise RuntimeError("Could not read the error-memory status") from exc
        finally:
            connection.close()

    def recent_events(self, limit=100):
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
            raise ValueError("limit must be an integer from 1 to 500")
        rows = self.redis_client.xrevrange(
            TELEMETRY_KEY,
            max="+",
            min="-",
            count=limit,
        )
        events = []
        for event_id, fields in rows:
            payload = fields.get("data")
            if not isinstance(payload, str):
                raise ValueError(f"Telemetry event {event_id} has no data field")
            event = json.loads(payload)
            if not isinstance(event, dict):
                raise ValueError(f"Telemetry event {event_id} is not an object")
            events.append({"id": event_id, **event})
        return events

    def github_webhook(self, raw_body, headers):
        return handle_github_webhook(
            raw_body,
            headers,
            self.redis_client,
            secret=self.webhook_secret,
        )


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, service):
        self.service = service
        super().__init__(address, _Handler)


class _Handler(BaseHTTPRequestHandler):
    server: _Server

    def log_message(self, format_string, *args):
        print(
            json.dumps(
                {
                    "component": "command-center",
                    "client": self.client_address[0],
                    "message": format_string % args,
                }
            )
        )

    def _send_json(self, status_code, value):
        content = json.dumps(value, sort_keys=True).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(content)

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/":
            self._send_dashboard()
            return
        try:
            if parsed.path == "/api/health":
                self._send_json(200, self.server.service.health())
            elif parsed.path == "/api/overview":
                self._send_json(200, self.server.service.overview())
            elif parsed.path == "/api/events":
                self._send_json(
                    200,
                    {"events": self.server.service.recent_events()},
                )
            elif parsed.path == "/api/events/stream":
                self._send_event_stream()
            else:
                self._send_json(404, {"error": "not_found"})
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(400, {"error": str(exc)})
        except Exception as exc:
            self._send_json(
                503,
                {
                    "error": "command_center_dependency_unavailable",
                    "detail": type(exc).__name__,
                },
            )

    def do_POST(self):
        if urlparse(self.path).path != "/webhooks/github":
            self._send_json(404, {"error": "not_found"})
            return
        content_length = self.headers.get("Content-Length")
        if content_length is None or not content_length.isdecimal():
            self._send_json(400, {"error": "invalid_content_length"})
            return
        length = int(content_length)
        if length > WEBHOOK_BODY_LIMIT:
            self._send_json(413, {"error": "payload_too_large"})
            return
        raw_body = self.rfile.read(length)
        if len(raw_body) != length:
            self._send_json(400, {"error": "incomplete_body"})
            return
        try:
            status, response = self.server.service.github_webhook(
                raw_body,
                self.headers,
            )
        except RedisError as exc:
            self._send_json(
                503,
                {
                    "error": "webhook_queue_unavailable",
                    "detail": type(exc).__name__,
                },
            )
            return
        self._send_json(status, response)

    def _send_dashboard(self):
        content = DASHBOARD_PATH.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; connect-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'",
        )
        self.end_headers()
        self.wfile.write(content)

    def _send_event_stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        cursor = self.headers.get("Last-Event-ID")
        if cursor is None:
            latest = self.server.service.redis_client.xrevrange(
                TELEMETRY_KEY,
                max="+",
                min="-",
                count=1,
            )
            cursor = latest[0][0] if latest else "0-0"
        deadline = time.monotonic() + 55
        try:
            while time.monotonic() < deadline:
                response = self.server.service.redis_client.xread(
                    {TELEMETRY_KEY: cursor},
                    count=25,
                    block=1000,
                )
                if not response:
                    self.wfile.write(b": keep-alive\n\n")
                    self.wfile.flush()
                    continue
                for _, entries in response:
                    for event_id, fields in entries:
                        payload = fields.get("data")
                        if not isinstance(payload, str):
                            continue
                        json.loads(payload)
                        cursor = event_id
                        frame = (
                            f"id: {event_id}\n"
                            f"data: {payload}\n\n"
                        ).encode("utf-8")
                        self.wfile.write(frame)
                        self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            return


def create_server(
    host=None,
    port=None,
    redis_client=None,
    database_url=None,
    webhook_secret=None,
):
    if redis_client is None:
        from redis import Redis

        redis_client = Redis.from_url(
            os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
            decode_responses=True,
        )
    redis_client.ping()
    service = CommandCenterService(
        redis_client,
        database_url=database_url,
        webhook_secret=webhook_secret,
    )
    return _Server(
        (
            (
                host
                if host is not None
                else os.getenv("COMMAND_CENTER_HOST", "127.0.0.1")
            ),
            int(
                port
                if port is not None
                else os.getenv("COMMAND_CENTER_PORT", "8765")
            ),
        ),
        service,
    )


def main():
    load_dotenv()
    server = create_server()
    print(
        json.dumps(
            {
                "component": "command-center",
                "status": "listening",
                "host": server.server_address[0],
                "port": server.server_address[1],
            }
        )
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

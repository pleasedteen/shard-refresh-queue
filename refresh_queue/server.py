"""HTTP front end for the refresh queue.

Each request runs on its own thread with its own SQLite connection, so a worker
that is busy building an index (and holding a lease) never blocks other workers
from claiming shards or renewing their leases.  A worker process that is paused
(or killed) does not hold any server-side lock: its lease simply ages out.

The server is deliberately thin; all state lives in SQLite, so any number of
queue processes can share one database if desired, and a restart recovers
everything from disk.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .core import RefreshQueue
from .errors import InvalidArtifact, QueueError

CHUNK = 1 << 16


def _json_bytes(obj) -> bytes:
    return json.dumps(obj, separators=(",", ":")).encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    server_version = "RefreshQueue/1.0"
    protocol_version = "HTTP/1.1"

    # -- plumbing --------------------------------------------------------
    @property
    def queue(self) -> RefreshQueue:
        return self.server.queue  # type: ignore[attr-defined]

    def log_message(self, fmt, *args):  # quieter default logging
        if os.environ.get("RQ_VERBOSE"):
            sys.stderr.write("[http] " + (fmt % args) + "\n")

    def finish(self):
        # One handler instance == one client connection (possibly several
        # keep-alive requests).  Release its SQLite connection when it closes
        # so idle clients never pin database handles.
        try:
            super().finish()
        finally:
            try:
                self.queue.store.close()
            except Exception:
                pass

    def _send_json(self, status: int, obj, extra_headers: dict | None = None) -> None:
        body = _json_bytes(obj)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _error(self, exc: QueueError) -> None:
        payload = {"error": {"code": exc.code, "message": exc.message, **exc.details}}
        extra = {}
        retry = getattr(exc, "retry_after_ms", None)
        if retry is not None:
            extra["Retry-After"] = str(max(1, int(round(retry / 1000.0))))
            payload["retry_after_ms"] = retry
        self._send_json(exc.status, payload, extra)

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length", "0") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            obj = json.loads(raw)
        except json.JSONDecodeError:
            from .errors import Conflict

            raise Conflict("request body is not valid JSON")
        if not isinstance(obj, dict):
            from .errors import Conflict

            raise Conflict("request body must be a JSON object")
        return obj

    # -- routing ---------------------------------------------------------
    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def _dispatch(self, method: str) -> None:
        try:
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            query = parse_qs(parsed.query)
            parts = [p for p in path.split("/") if p]
            if method == "GET" and parts == ["health"]:
                return self._send_json(
                    200,
                    {
                        "ok": True,
                        "lease_ttl_ms": self.queue.lease_ttl_ms,
                        "capacity": self.queue.max_live_shards,
                        "max_live_shards": self.queue.max_live_shards,
                    },
                )
            if method == "GET" and parts == ["v1", "stats"]:
                return self._send_json(200, self.queue.stats())
            if method == "GET" and parts == ["v1", "pending"]:
                return self._send_json(200, {"pending": self.queue.pending_shards()})
            if method == "POST" and parts == ["v1", "requests"]:
                return self._post_request()
            if method == "POST" and parts == ["v1", "leases", "claim"]:
                return self._post_claim()
            if len(parts) == 4 and parts[:2] == ["v1", "leases"] and method == "POST":
                token, action = parts[2], parts[3]
                if action == "renew":
                    return self._send_json(200, {"lease": self.queue.renew(token).as_dict()})
                if action == "release":
                    self.queue.release(token)
                    return self._send_json(200, {"released": True})
                if action == "commit":
                    return self._post_commit(token)
                return self._send_json(404, {"error": {"code": "not_found", "message": "unknown action"}})
            if len(parts) == 4 and parts[:2] == ["v1", "attempts"] and parts[3] == "events" and method == "POST":
                return self._post_attempt_events(parts[2])
            if len(parts) == 3 and parts[:2] == ["v1", "shards"] and method == "GET":
                return self._send_json(200, self.queue.get_published(parts[2]))
            if len(parts) == 4 and parts[:2] == ["v1", "shards"] and parts[3] == "state" and method == "GET":
                return self._send_json(200, self.queue.get_shard_state(parts[2]))
            if len(parts) == 4 and parts[:2] == ["v1", "shards"] and parts[3] == "timeline" and method == "GET":
                return self._get_timeline(parts[2], query)
            if len(parts) == 4 and parts[:2] == ["v1", "shards"] and parts[3] == "index" and method == "GET":
                return self._get_index(parts[2])
            self._send_json(404, {"error": {"code": "not_found", "message": "no such route"}})
        except QueueError as e:
            self._error(e)
        except BrokenPipeError:
            pass
        except Exception as e:  # pragma: no cover - defensive
            if os.environ.get("RQ_VERBOSE"):
                traceback.print_exc()
            self._send_json(
                500, {"error": {"code": "internal", "message": f"{type(e).__name__}: {e}"}}
            )

    # -- handlers --------------------------------------------------------
    def _post_request(self) -> None:
        body = self._read_body()
        try:
            request_id = str(body["request_id"])
            shard_id = str(body["shard_id"])
            version = int(body["version"])
        except (KeyError, TypeError, ValueError):
            from .errors import Conflict

            raise Conflict("request_id, shard_id and integer version are required")
        result = self.queue.submit(request_id, shard_id, version)
        self._send_json(200, result.as_dict())

    def _post_claim(self) -> None:
        body = self._read_body()
        worker_id = str(body.get("worker_id") or "anon")
        lease = self.queue.claim(worker_id)
        self._send_json(200, {"lease": lease.as_dict() if lease else None})

    def _post_commit(self, token: str) -> None:
        body = self._read_body()
        staged = body.get("staged_path")
        if not isinstance(staged, str) or not staged:
            raise InvalidArtifact("staged_path is required")
        result = self.queue.commit(token, staged)
        self._send_json(200, result)

    def _post_attempt_events(self, attempt_id: str) -> None:
        body = self._read_body()
        events = body.get("events")
        if not isinstance(events, list):
            from .errors import Conflict

            raise Conflict("request body must contain an 'events' array")
        result = self.queue.record_worker_events(attempt_id, events)
        self._send_json(200, result)

    def _get_timeline(self, shard_id: str, query: dict) -> None:
        def _int(name: str, default: int) -> int:
            raw = query.get(name, [str(default)])[0]
            try:
                return int(raw)
            except (TypeError, ValueError):
                from .errors import Conflict

                raise Conflict(f"query parameter {name} must be an integer")

        after = _int("after", 0)
        limit = _int("limit", 200)
        attempt_vals = query.get("attempt") or query.get("attempt_id")
        attempt_id = attempt_vals[0] if attempt_vals else None
        result = self.queue.timeline(
            shard_id, after=after, limit=limit, attempt_id=attempt_id
        )
        self._send_json(200, result)

    def _get_index(self, shard_id: str) -> None:
        info = self.queue.get_published(shard_id)
        path = info["path"]
        size = os.path.getsize(path)
        self.send_response(200)
        self.send_header("Content-Type", "application/x-rqidx")
        self.send_header("Content-Length", str(size))
        self.send_header("X-Published-Version", str(info["version"]))
        self.send_header("X-Index-Size", str(size))
        self.send_header("X-Index-SHA256", info["sha256"] or "")
        self.end_headers()
        # Stream in fixed-size chunks: the index is never loaded into memory.
        with open(path, "rb") as f:
            while True:
                chunk = f.read(CHUNK)
                if not chunk:
                    break
                self.wfile.write(chunk)


class QueueServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr: tuple[str, int], queue: RefreshQueue):
        super().__init__(addr, Handler)
        self.queue = queue

    def server_bind(self):  # allow ephemeral port queries via server_address
        super().server_bind()


def serve(
    db_path: str,
    published_dir: str,
    staging_dir: str,
    host: str = "127.0.0.1",
    port: int = 0,
    max_live_shards: int = 4,
    lease_ttl_ms: int = 5_000,
    ready_file: str | None = None,
) -> None:
    queue = RefreshQueue(
        db_path,
        published_dir,
        staging_dir,
        max_live_shards=max_live_shards,
        lease_ttl_ms=lease_ttl_ms,
    )
    server = QueueServer((host, port), queue)
    actual_host, actual_port = server.server_address[:2]
    info = {"host": actual_host, "port": actual_port, "url": f"http://{actual_host}:{actual_port}"}
    if ready_file:
        tmp = ready_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(info, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, ready_file)
    try:
        server.serve_forever(poll_interval=0.05)
    finally:
        server.server_close()

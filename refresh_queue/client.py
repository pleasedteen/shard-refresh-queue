"""HTTP client used by worker processes and by tests."""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from typing import Any


class ClientError(Exception):
    def __init__(self, status: int, code: str, message: str, payload: dict[str, Any]):
        super().__init__(f"{status} {code}: {message}")
        self.status = status
        self.code = code
        self.message = message
        self.payload = payload


class QueueClient:
    def __init__(self, base_url: str, timeout: float = 10.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    # -- low level -------------------------------------------------------
    def _request(self, method: str, path: str, body: dict | None = None) -> Any:
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                payload = json.loads(raw)
            except Exception:
                payload = {"error": {"code": "http_error", "message": raw.decode("utf-8", "replace")}}
            err = payload.get("error", {})
            raise ClientError(e.code, err.get("code", "error"), err.get("message", str(e)), payload)

    # -- API -------------------------------------------------------------
    def health(self) -> dict:
        return self._request("GET", "/health")

    def submit(self, request_id: str, shard_id: str, version: int) -> dict:
        return self._request(
            "POST",
            "/v1/requests",
            {"request_id": request_id, "shard_id": shard_id, "version": version},
        )

    def submit_with_retry(
        self, request_id: str, shard_id: str, version: int, deadline_s: float = 30.0
    ) -> dict:
        """Retry only the idempotent admission call while the queue is full."""
        end = time.monotonic() + deadline_s
        while True:
            try:
                return self.submit(request_id, shard_id, version)
            except ClientError as e:
                if e.status != 429 or time.monotonic() >= end:
                    raise
                retry_ms = e.payload.get("retry_after_ms", 200)
                time.sleep(min(retry_ms / 1000.0, 0.5))

    def claim(self, worker_id: str) -> dict | None:
        out = self._request("POST", "/v1/leases/claim", {"worker_id": worker_id})
        return out.get("lease")

    def renew(self, token: str) -> dict:
        return self._request("POST", f"/v1/leases/{token}/renew")["lease"]

    def release(self, token: str) -> None:
        self._request("POST", f"/v1/leases/{token}/release")

    def commit(self, token: str, staged_path: str) -> dict:
        return self._request(
            "POST", f"/v1/leases/{token}/commit", {"staged_path": staged_path}
        )

    def get_progress(self, token: str) -> dict | None:
        """Queue-acked resume point for the lease's pinned version."""
        return self._request("POST", f"/v1/leases/{token}/progress").get("progress")

    def confirm_progress(
        self,
        token: str,
        batch_index: int,
        docs_done: int,
        total_docs: int,
        run_path: str,
    ) -> dict:
        """Durably confirm one batch; returns the authoritative progress row."""
        return self._request(
            "POST",
            f"/v1/leases/{token}/progress/confirm",
            {
                "batch_index": batch_index,
                "docs_done": docs_done,
                "total_docs": total_docs,
                "run_path": run_path,
            },
        )["progress"]

    def shard(self, shard_id: str) -> dict:
        return self._request("GET", f"/v1/shards/{shard_id}")

    def shard_state(self, shard_id: str) -> dict:
        return self._request("GET", f"/v1/shards/{shard_id}/state")

    def stats(self) -> dict:
        return self._request("GET", "/v1/stats")

    def download_index(self, shard_id: str, dest_path: str) -> dict:
        """Stream the complete published index for a shard to ``dest_path``."""
        url = f"{self.base_url}/v1/shards/{shard_id}/index"
        with urllib.request.urlopen(url, timeout=self.timeout) as resp:
            meta = {
                "version": int(resp.headers["X-Published-Version"]),
                "size": int(resp.headers["X-Index-Size"]),
                "sha256": resp.headers["X-Index-SHA256"],
            }
            with open(dest_path, "wb") as f:
                while True:
                    chunk = resp.read(1 << 16)
                    if not chunk:
                        break
                    f.write(chunk)
        return meta

"""Error types shared by the queue core, HTTP server and client."""

from __future__ import annotations

from typing import Any


class QueueError(Exception):
    status = 400
    code = "bad_request"

    def __init__(self, message: str, **details: Any):
        super().__init__(message)
        self.message = message
        self.details = details


class Conflict(QueueError):
    status = 409
    code = "conflict"


class LeaseLost(QueueError):
    status = 410
    code = "lease_lost"


class RequestRejected(QueueError):
    status = 429
    code = "capacity_exhausted"

    def __init__(self, message: str, retry_after_ms: int = 250, **details: Any):
        super().__init__(message, **details)
        self.retry_after_ms = retry_after_ms


class NotFound(QueueError):
    status = 404
    code = "not_found"


class InvalidArtifact(QueueError):
    status = 422
    code = "invalid_artifact"


class StorageError(QueueError):
    status = 500
    code = "storage_error"


class ServiceBusy(QueueError):
    status = 503
    code = "service_busy"

    def __init__(self, message: str, retry_after_ms: int = 100, **details: Any):
        super().__init__(message, **details)
        self.retry_after_ms = retry_after_ms

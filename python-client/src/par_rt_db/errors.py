"""Error envelope, codes, and the precondition-retry helper."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from enum import StrEnum
from typing import Any


class ErrorCode(StrEnum):
    """Wire error codes (SCREAMING_SNAKE_CASE), each mapped to an HTTP status."""

    UNAUTHORIZED = "UNAUTHORIZED"
    FORBIDDEN = "FORBIDDEN"
    NOT_FOUND = "NOT_FOUND"
    PRECONDITION_FAILED = "PRECONDITION_FAILED"
    CONFLICT = "CONFLICT"
    SCHEMA_VIOLATION = "SCHEMA_VIOLATION"
    BAD_REQUEST = "BAD_REQUEST"
    INTERNAL = "INTERNAL"
    RATE_LIMITED = "RATE_LIMITED"
    QUOTA_EXCEEDED = "QUOTA_EXCEEDED"
    #: ARC-013: requested ``protocolVersion`` (WS ``auth`` frame or the
    #: ``X-Rtdb-Protocol`` HTTP header) is newer than the server's.
    UNSUPPORTED_PROTOCOL = "UNSUPPORTED_PROTOCOL"
    #: F7 change feed: ``GET /api/db/{db}/changes`` ``since`` cursor predates
    #: retention or is ahead of the log head (HTTP 410).
    CURSOR_EXPIRED = "CURSOR_EXPIRED"
    #: Per-database read-only freeze (``PATCH /admin/db/{db}/readonly``);
    #: client-plane document writes are rejected while frozen (HTTP 409).
    READ_ONLY = "READ_ONLY"
    #: Server overload: pool-acquire timeouts fast-fail as capacity, not a
    #: bug (HTTP 503); clients retry with backoff.
    OVERLOADED = "OVERLOADED"
    #: The path matches a route but not with the request's HTTP method
    #: (HTTP 405). HTTP-only: the WS transport has no methods.
    METHOD_NOT_ALLOWED = "METHOD_NOT_ALLOWED"
    #: An upload exceeded ``RTDB_MAX_FILE_SIZE``; the message names the limit
    #: in bytes (HTTP 413). HTTP-only.
    PAYLOAD_TOO_LARGE = "PAYLOAD_TOO_LARGE"
    NOT_CONFIGURED = "NOT_CONFIGURED"
    IDEMPOTENCY_MISMATCH = "IDEMPOTENCY_MISMATCH"


_STATUS: dict[ErrorCode, int] = {
    ErrorCode.BAD_REQUEST: 400,
    ErrorCode.UNAUTHORIZED: 401,
    ErrorCode.FORBIDDEN: 403,
    ErrorCode.NOT_FOUND: 404,
    ErrorCode.PRECONDITION_FAILED: 409,
    ErrorCode.CONFLICT: 409,
    ErrorCode.SCHEMA_VIOLATION: 422,
    ErrorCode.INTERNAL: 500,
    ErrorCode.RATE_LIMITED: 429,
    ErrorCode.QUOTA_EXCEEDED: 507,
    ErrorCode.UNSUPPORTED_PROTOCOL: 400,
    ErrorCode.CURSOR_EXPIRED: 410,
    ErrorCode.READ_ONLY: 409,
    ErrorCode.OVERLOADED: 503,
    ErrorCode.METHOD_NOT_ALLOWED: 405,
    ErrorCode.PAYLOAD_TOO_LARGE: 413,
    ErrorCode.NOT_CONFIGURED: 503,
    ErrorCode.IDEMPOTENCY_MISMATCH: 409,
}


class RtDbError(Exception):
    """The single client error type. Mirrors the server's ``{code, message,
    retryAfter?}`` envelope."""

    code: ErrorCode
    message: str
    retry_after: int | None

    def __init__(
        self,
        code: ErrorCode | str,
        message: str,
        retry_after: int | None = None,
    ) -> None:
        self.code = code if isinstance(code, ErrorCode) else ErrorCode(code)
        self.message = message
        self.retry_after = retry_after
        super().__init__(f"{self.code.value}: {message}")

    @property
    def status_code(self) -> int:
        """HTTP status this code maps to."""
        return _STATUS[self.code]

    @classmethod
    def from_envelope(cls, envelope: dict[str, Any]) -> RtDbError:
        """Build from a parsed ``{code, message, retryAfter?}`` body."""
        try:
            code = ErrorCode(envelope.get("code", "INTERNAL"))
        except ValueError:
            code = ErrorCode.INTERNAL
        raw_retry = envelope.get("retryAfter")
        retry_after = raw_retry if isinstance(raw_retry, int) else None
        return cls(code, str(envelope.get("message", "")), retry_after)

    @classmethod
    def from_http(cls, status: int, body: bytes | str | None) -> RtDbError:
        """Non-2xx response -> RtDbError. Parses ``{code,message}`` if present."""
        if body is None:
            return cls(ErrorCode.INTERNAL, f"request failed with status {status}")
        raw = body.decode("utf-8") if isinstance(body, bytes) else body
        try:
            env = json.loads(raw)
        except (ValueError, TypeError):
            return cls(ErrorCode.INTERNAL, f"request failed with status {status}")
        if isinstance(env, dict) and "code" in env:
            # The body's {code, message} envelope is authoritative.
            return cls.from_envelope(env)
        return cls(ErrorCode.INTERNAL, f"request failed with status {status}")


async def retry_on_precondition[T](
    fn: Callable[[], Awaitable[T]],
    *,
    max_attempts: int = 5,
) -> T:
    """Call ``fn`` until it succeeds, retrying only on PRECONDITION_FAILED (OCC)."""
    last: RtDbError | None = None
    for _ in range(max_attempts):
        try:
            return await fn()
        except RtDbError as err:
            last = err
            if err.code is not ErrorCode.PRECONDITION_FAILED:
                raise
    assert last is not None
    raise last

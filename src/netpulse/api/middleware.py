"""Pure-ASGI middleware: trace context, request logging, localhost guard."""

from __future__ import annotations

import logging
from urllib.parse import parse_qs

from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from netpulse.core.clock import ClockGuard
from netpulse.core.config import Settings
from netpulse.core.errors import ErrorCode, error_response
from netpulse.core.lifecycle import Lifecycle
from netpulse.core.security import verify_token
from netpulse.core.trace import resolve_trace_id, trace_scope

logger = logging.getLogger(__name__)

TOKEN_HEADER = b"x-netpulse-token"
MUTATING_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})


def get_header(scope: Scope, name: bytes) -> str | None:
    for key, value in scope.get("headers", ()):
        if key == name:
            return value.decode("latin-1")
    return None


def count_headers(scope: Scope, name: bytes) -> int:
    return sum(1 for key, _ in scope.get("headers", ()) if key == name)


class TraceContextMiddleware:
    """Binds the request trace_id, echoes it, and converts crashes to envelopes."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return

        trace_id = resolve_trace_id(get_header(scope, b"x-trace-id"))
        scope.setdefault("state", {})["trace_id"] = trace_id
        started = False

        async def send_with_trace(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
                MutableHeaders(scope=message)["X-Trace-Id"] = trace_id
            await send(message)

        with trace_scope(trace_id):
            try:
                await self.app(scope, receive, send_with_trace)
            except Exception:
                logger.exception("unhandled error", extra={"event": "unhandled_error"})
                if scope["type"] != "http" or started:
                    raise
                response = error_response(
                    500, ErrorCode.INTERNAL_ERROR, "An internal error occurred."
                )
                await response(scope, receive, send_with_trace)


class RequestLogMiddleware:
    """Logs one structured line per HTTP request. The query string is never logged."""

    def __init__(self, app: ASGIApp, guard: ClockGuard) -> None:
        self.app = app
        self._guard = guard

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        start = self._guard.monotonic()
        status = 0

        async def send_logged(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_logged)
        except Exception:
            # The outer trace middleware turns this into a 500 envelope.
            status = status or 500
            raise
        finally:
            logger.info(
                "request",
                extra={
                    "event": "request",
                    "method": scope["method"],
                    "path": scope["path"],
                    "status": status,
                    "duration_ms": round(self._guard.elapsed_since(start) * 1000.0, 1),
                },
            )


class DrainingMiddleware:
    """Returns 503 to anything that reaches the application while shutting down."""

    def __init__(self, app: ASGIApp, lifecycle: Lifecycle) -> None:
        self.app = app
        self._lifecycle = lifecycle

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] in ("http", "websocket") and self._lifecycle.draining:
            if scope["type"] == "websocket":
                await receive()
                await send({"type": "websocket.close", "code": 1013})
                return
            response = error_response(
                503, ErrorCode.SERVER_SHUTTING_DOWN, "The daemon is shutting down."
            )
            await response(scope, receive, send)
            return
        await self.app(scope, receive, send)


class LocalhostGuardMiddleware:
    """Enforces Host, Origin and session-token rules (SPEC section 9.1).

    `/api/*` requires X-NetPulse-Token and `/ws/*` requires `?token=`. Other paths
    (static dashboard assets) load without a token because a browser navigation cannot
    send custom headers; the dashboard reads the token from the URL fragment.
    """

    def __init__(self, app: ASGIApp, settings: Settings, token: str) -> None:
        self.app = app
        self._allowed_hosts = settings.allowed_hosts
        self._allowed_origin = settings.allowed_origin
        self._token = token

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return

        is_ws = scope["type"] == "websocket"
        host = get_header(scope, b"host")
        if host is None or host.lower() not in self._allowed_hosts:
            await self._reject(scope, receive, send, 403, ErrorCode.FORBIDDEN_ORIGIN, "Host not allowed.")
            return

        origin = get_header(scope, b"origin")
        checks_origin = is_ws or scope["method"] in MUTATING_METHODS
        if checks_origin and (
            count_headers(scope, b"origin") > 1
            or (origin is not None and origin != self._allowed_origin)
        ):
            await self._reject(scope, receive, send, 403, ErrorCode.FORBIDDEN_ORIGIN, "Origin not allowed.")
            return

        path = scope["path"]
        if path.startswith("/api/") or path.startswith("/ws/"):
            if is_ws:
                query = parse_qs(scope.get("query_string", b"").decode("latin-1"))
                presented = (query.get("token") or [None])[0]
            elif count_headers(scope, TOKEN_HEADER) > 1:
                presented = None
            else:
                presented = get_header(scope, TOKEN_HEADER)
            if not verify_token(presented, self._token):
                await self._reject(scope, receive, send, 401, ErrorCode.UNAUTHORIZED, "Missing or invalid session token.")
                return

        await self.app(scope, receive, send)

    @staticmethod
    async def _reject(
        scope: Scope,
        receive: Receive,
        send: Send,
        status: int,
        code: ErrorCode,
        message: str,
    ) -> None:
        logger.warning(
            "request rejected",
            extra={"event": "request_rejected", "code": code.value, "path": scope["path"]},
        )
        if scope["type"] == "websocket":
            await receive()
            await send({"type": "websocket.close", "code": 1008})
            return
        await error_response(status, code, message)(scope, receive, send)

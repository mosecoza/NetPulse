"""FastAPI application factory."""

from __future__ import annotations

from fastapi import FastAPI

from netpulse import __version__
from netpulse.api.middleware import (
    LocalhostGuardMiddleware,
    RequestLogMiddleware,
    TraceContextMiddleware,
)
from netpulse.core.clock import ClockGuard, SystemClock
from netpulse.core.config import Settings
from netpulse.core.errors import register_exception_handlers


def create_app(
    settings: Settings,
    token: str,
    *,
    guard: ClockGuard | None = None,
) -> FastAPI:
    # Interactive docs are disabled; the schema lives under /api/ and needs the token.
    app = FastAPI(
        title="NetPulse Local",
        version=__version__,
        docs_url=None,
        redoc_url=None,
        openapi_url="/api/openapi.json",
    )
    app.state.settings = settings
    app.state.guard = guard or ClockGuard(SystemClock())
    register_exception_handlers(app)

    # Added innermost first: the last middleware added is the outermost layer.
    app.add_middleware(LocalhostGuardMiddleware, settings=settings, token=token)
    app.add_middleware(RequestLogMiddleware, guard=app.state.guard)
    app.add_middleware(TraceContextMiddleware)
    return app

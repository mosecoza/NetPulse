"""FastAPI application factory."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from netpulse import __version__
from netpulse.api.middleware import (
    DrainingMiddleware,
    LocalhostGuardMiddleware,
    RequestLogMiddleware,
    TraceContextMiddleware,
)
from netpulse.core.clock import ClockGuard, SystemClock
from netpulse.core.config import Settings
from netpulse.core.errors import register_exception_handlers
from netpulse.core.lifecycle import Lifecycle
from netpulse.runtime import Runtime


def create_app(
    settings: Settings,
    token: str,
    *,
    guard: ClockGuard | None = None,
    runtime: Runtime | None = None,
) -> FastAPI:
    """Build the app. With a runtime, its lifespan opens storage, reconciles jobs, and
    performs the graceful shutdown."""
    if runtime is not None:
        guard = runtime.guard
        lifecycle = runtime.lifecycle
    else:
        guard = guard or ClockGuard(SystemClock())
        lifecycle = Lifecycle(guard)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if runtime is None:
            yield
            return
        try:
            await runtime.start()
        except BaseException:
            await runtime.shutdown()
            raise
        try:
            yield
        finally:
            await runtime.shutdown()

    # Interactive docs are disabled; the schema lives under /api/ and needs the token.
    app = FastAPI(
        title="NetPulse Local",
        version=__version__,
        docs_url=None,
        redoc_url=None,
        openapi_url="/api/openapi.json",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.guard = guard
    app.state.runtime = runtime
    app.state.lifecycle = lifecycle
    register_exception_handlers(app)

    # Added innermost first: the last middleware added is the outermost layer.
    app.add_middleware(DrainingMiddleware, lifecycle=lifecycle)
    app.add_middleware(LocalhostGuardMiddleware, settings=settings, token=token)
    app.add_middleware(RequestLogMiddleware, guard=guard)
    app.add_middleware(TraceContextMiddleware)
    return app

"""Shared test doubles."""

from __future__ import annotations

import asyncio
import logging
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import APIRouter, WebSocket
from fastapi.testclient import TestClient

from netpulse.api.app import create_app
from netpulse.core.config import Settings
from netpulse.core.logging_setup import install_trace_record_factory

install_trace_record_factory()
# Keep expected warnings (for example rejected requests) out of the test output.
logging.getLogger("netpulse").addHandler(logging.NullHandler())
TOKEN = "test-token-0123456789abcdefghijklmnopqrstuvwxyzABC"
BASE_URL = "http://127.0.0.1:8080"


class ManualClock:
    """Deterministic clock; wall-clock and monotonic time move independently."""

    def __init__(self, wall: datetime | None = None, mono: float = 1000.0) -> None:
        self.wall = wall or datetime(2026, 11, 11, 12, 0, 0, tzinfo=timezone.utc)
        self.mono = mono

    def utc_now(self) -> datetime:
        return self.wall

    def monotonic(self) -> float:
        return self.mono

    def advance(self, seconds: float) -> None:
        """Normal passage of time on both clocks."""
        self.wall += timedelta(seconds=seconds)
        self.mono += seconds

    def step_wall(self, seconds: float) -> None:
        """An administrative wall-clock change; monotonic time is unaffected."""
        self.wall += timedelta(seconds=seconds)


def probe_router() -> APIRouter:
    """Routes used only to exercise middleware behavior."""
    router = APIRouter()
    log = logging.getLogger("netpulse.test.probe")

    @router.get("/api/probe")
    async def probe_get():
        return {"ok": True}

    @router.post("/api/probe")
    async def probe_post():
        return {"ok": True}

    @router.get("/api/probe/boom")
    async def probe_boom():
        raise RuntimeError("secret internal detail")

    @router.get("/api/probe/task-log")
    async def probe_task_log():
        async def child():
            log.info("from child task")

        await asyncio.create_task(child())
        return {"ok": True}

    @router.get("/api/probe/typed/{count}")
    async def probe_typed(count: int):
        return {"count": count}

    @router.websocket("/ws/probe")
    async def probe_ws(websocket: WebSocket):
        await websocket.accept()
        await websocket.send_text("hello")
        await websocket.close()

    return router


class AppFixture:
    """Builds an app in a temporary data directory and cleans it up."""

    def __init__(self, *, routers: list[APIRouter] | None = None, **app_kwargs) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.settings = Settings(port=8080, data_dir=Path(self._tmp.name))
        self.app = create_app(self.settings, TOKEN, **app_kwargs)
        for router in routers if routers is not None else [probe_router()]:
            self.app.include_router(router)

    def client(self, **kwargs) -> TestClient:
        return TestClient(self.app, base_url=BASE_URL, **kwargs)

    def close(self) -> None:
        self._tmp.cleanup()

"""Test-only server: the real daemon stack with a fake job runner, for shutdown gate tests.

Environment: NP_PORT, NP_DATA, NP_TOKEN. Not part of the shipped package.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import threading
from pathlib import Path

from fastapi import WebSocket, WebSocketDisconnect

from netpulse.api.app import create_app
from netpulse.api.jobs import build_trigger_router
from netpulse.core.config import Settings
from netpulse.core.enums import JobStatus
from netpulse.core.jobs import JobContext, JobOutcome
from netpulse.core.logging_setup import configure_logging
from netpulse.main import run_server
from netpulse.runtime import Runtime


class HoldingRunner:
    async def run(self, ctx: JobContext) -> JobOutcome:
        await asyncio.sleep(3600)
        return JobOutcome(JobStatus.COMPLETED)


def build() -> tuple:
    settings = Settings(port=int(os.environ["NP_PORT"]), data_dir=Path(os.environ["NP_DATA"]))
    runtime = Runtime(settings)
    app = create_app(settings, os.environ["NP_TOKEN"], runtime=runtime)
    service = runtime.make_job_service(
        endpoint="/api/speedtest/run", run_kind="st", runner=HoldingRunner()
    )
    app.include_router(build_trigger_router(service=service))

    @app.websocket("/ws/probe")
    async def probe(websocket: WebSocket):
        await websocket.accept()
        runtime.lifecycle.register_websocket(websocket)
        try:
            while True:
                await websocket.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            runtime.lifecycle.unregister_websocket(websocket)

    @app.post("/api/test/spawn-child")
    async def spawn_child():
        child = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "import time; time.sleep(300)"
        )
        runtime.lifecycle.register_child(child)
        return {"pid": child.pid}

    @app.get("/api/test/slow")
    async def slow():
        logging.getLogger(__name__).info("slow request started", extra={"event": "slow_started"})
        await asyncio.sleep(40)
        return {"ok": True}

    @app.post("/api/test/stubborn")
    async def start_stubborn_task():
        async def stubborn():
            while True:
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    continue

        runtime.lifecycle.spawn(stubborn(), name="test-stubborn")
        return {"ok": True}

    @app.post("/api/test/hold-write")
    async def hold_write():
        started = threading.Event()
        release = threading.Event()

        def write():
            with runtime.db.write() as conn:
                conn.execute("CREATE TABLE IF NOT EXISTS shutdown_test_write (value INTEGER)")
                conn.execute("INSERT INTO shutdown_test_write VALUES (1)")
                started.set()
                if not release.wait(8):
                    raise TimeoutError("shutdown did not release the test writer")

        async def worker():
            pending = asyncio.create_task(asyncio.to_thread(write))
            try:
                await asyncio.shield(pending)
            finally:
                release.set()
                await pending

        runtime.lifecycle.spawn(worker(), name="test-write")
        if not await asyncio.to_thread(started.wait, 5):
            raise TimeoutError("test writer did not start")
        return {"ok": True}

    return app, runtime, settings


if __name__ == "__main__":
    configure_logging()
    sys.exit(run_server(*build()))

"""Deterministic job-runner double and helpers for job, idempotency and shutdown tests."""

from __future__ import annotations

import asyncio
import sqlite3
import tempfile
import threading
from pathlib import Path

from fastapi.testclient import TestClient

from netpulse.api.app import create_app
from netpulse.api.jobs import build_trigger_router
from netpulse.core.config import Settings
from netpulse.core.enums import JobStatus
from netpulse.core.jobs import JobContext, JobOutcome
from netpulse.core.trace import current_trace_id
from netpulse.runtime import Runtime

from support import BASE_URL, TOKEN

ENDPOINT = "/api/speedtest/run"
AUTH = {"X-NetPulse-Token": TOKEN}
K1 = "0b1c6a5e-8f2d-4e47-9a3b-5d6e7f8a9b0c"
K2 = "1c2d7b6f-9a3e-4f58-8b4c-6e7f8a9b0c1d"


class FakeJobRunner:
    """Completes immediately, or holds until released. Safe to drive from any thread."""

    def __init__(self, *, hold: bool = False, outcome: JobOutcome | None = None, error: Exception | None = None):
        self.calls: list[JobContext] = []
        self.trace_ids_seen: list[str | None] = []
        self.started = threading.Event()
        self.release = threading.Event()
        self.cancelled = threading.Event()
        self._outcome = outcome
        self._error = error
        if not hold:
            self.release.set()

    async def run(self, ctx: JobContext) -> JobOutcome:
        self.calls.append(ctx)
        self.trace_ids_seen.append(current_trace_id())
        self.started.set()
        try:
            while not self.release.is_set():
                await asyncio.sleep(0.005)
        except asyncio.CancelledError:
            self.cancelled.set()
            raise
        if self._error is not None:
            raise self._error
        return self._outcome or JobOutcome(JobStatus.COMPLETED, extra={"download_mbps": 123.45})


class RuntimeFixture:
    """A full app with storage in a temporary directory and one fake-runner endpoint."""

    def __init__(self, data_dir: Path | None = None, *, runner: FakeJobRunner | None = None, **runtime_kwargs):
        self._tmp = None
        if data_dir is None:
            self._tmp = tempfile.TemporaryDirectory()
            data_dir = Path(self._tmp.name)
        self.data_dir = data_dir
        self.settings = Settings(port=8080, data_dir=data_dir)
        self.runtime = Runtime(self.settings, **runtime_kwargs)
        self.runner = runner or FakeJobRunner()
        self.app = create_app(self.settings, TOKEN, runtime=self.runtime)
        self.service = self.runtime.make_job_service(endpoint=ENDPOINT, run_kind="st", runner=self.runner)
        self.app.include_router(build_trigger_router(service=self.service))

    def client(self) -> TestClient:
        return TestClient(self.app, base_url=BASE_URL)

    def close(self) -> None:
        if self._tmp is not None:
            self._tmp.cleanup()

    def job_rows(self):
        conn = sqlite3.connect(self.settings.db_path)
        conn.row_factory = sqlite3.Row
        try:
            return [dict(r) for r in conn.execute("SELECT * FROM idempotency_keys ORDER BY created_epoch")]
        finally:
            conn.close()

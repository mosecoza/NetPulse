import asyncio
import json
import logging
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from job_support import AUTH, ENDPOINT, K1, FakeJobRunner, RuntimeFixture

from netpulse.core.config import Settings
from netpulse.core.enums import JobFailureReason
from netpulse.runtime import Runtime
from netpulse.storage.database import Database
from netpulse.storage.idempotency import IdempotencyStore


class FakeWebSocket:
    def __init__(self, *, hang: bool = False, fail: bool = False) -> None:
        self.frames: list[str] = []
        self.close_code: int | None = None
        self._hang = hang
        self._fail = fail

    async def send_text(self, data: str) -> None:
        if self._hang:
            await asyncio.Event().wait()
        if self._fail:
            raise ConnectionResetError("client vanished")
        self.frames.append(data)

    async def close(self, code: int = 1000) -> None:
        self.close_code = code


class RuntimeTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.settings = Settings(port=8080, data_dir=Path(self._tmp.name))

    def runtime(self, **kwargs):
        return Runtime(self.settings, **kwargs)

    def make_service(self, runtime, runner):
        return runtime.make_job_service(endpoint=ENDPOINT, run_kind="st", runner=runner)

    def read_jobs(self):
        db = Database(self.settings.db_path)
        db.open()
        try:
            return IdempotencyStore(db).get(ENDPOINT, K1)
        finally:
            db.close()


class WebSocketShutdownTests(RuntimeTestCase):
    def test_clients_receive_server_shutdown_then_are_closed(self):
        async def scenario():
            runtime = self.runtime()
            client = FakeWebSocket()
            runtime.lifecycle.register_websocket(client)
            report = await runtime.shutdown()
            return runtime, client, report

        runtime, client, report = asyncio.run(scenario())
        self.assertTrue(report.clean)
        self.assertEqual(len(client.frames), 1)
        frame = json.loads(client.frames[0])
        self.assertEqual(frame["type"], "SERVER_SHUTDOWN")
        self.assertRegex(frame["ts_utc"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        self.assertEqual(client.close_code, 1001)

    def test_a_stalled_client_cannot_hold_up_other_clients_or_the_deadline(self):
        async def scenario():
            runtime = self.runtime()
            stalled, failing, healthy = FakeWebSocket(hang=True), FakeWebSocket(fail=True), FakeWebSocket()
            for ws in (stalled, failing, healthy):
                runtime.lifecycle.register_websocket(ws)
            started = time.monotonic()
            with self.assertLogs("netpulse.core.lifecycle", "WARNING"):
                report = await runtime.shutdown()
            return healthy, report, time.monotonic() - started

        with mock.patch("netpulse.runtime.WEBSOCKET_NOTIFY_SECONDS", 0.3):
            healthy, report, elapsed = asyncio.run(scenario())
        self.assertEqual(len(healthy.frames), 1)
        self.assertEqual(healthy.close_code, 1001)
        self.assertLess(elapsed, 3.0)
        self.assertTrue(report.clean, "a slow or failed client is best effort, not a shutdown failure")


class JobShutdownTests(RuntimeTestCase):
    def test_gate7_active_job_is_cancelled_and_recorded_failed_daemon_shutdown(self):
        runner = FakeJobRunner(hold=True)

        async def scenario():
            runtime = self.runtime()
            await runtime.start()
            service = self.make_service(runtime, runner)
            response = await service.submit(K1)
            for _ in range(500):
                if runner.started.is_set():
                    break
                await asyncio.sleep(0.01)
            report = await runtime.shutdown()
            return runtime, response, report

        runtime, response, report = asyncio.run(scenario())
        self.assertTrue(report.clean, report.errors)
        self.assertTrue(runner.cancelled.is_set())
        self.assertFalse(runtime.db.is_open)
        record = self.read_jobs()
        self.assertEqual((record.status.value, record.status_code), ("FAILED", 200))
        self.assertEqual(record.response["reason"], "DAEMON_SHUTDOWN")
        self.assertEqual(record.response["run_id"], response.body["run_id"])

    def test_reopened_database_keeps_data_and_replay_is_stable_after_restart(self):
        runner = FakeJobRunner(hold=True)

        async def first_process():
            runtime = self.runtime()
            await runtime.start()
            await self.make_service(runtime, runner).submit(K1)
            await runtime.shutdown()

        async def second_process():
            runtime = self.runtime()
            await runtime.start()  # reconciliation finds nothing left RUNNING
            service = self.make_service(runtime, FakeJobRunner())
            replays = [await service.submit(K1) for _ in range(2)]
            await runtime.shutdown()
            return replays

        asyncio.run(first_process())
        replays = asyncio.run(second_process())
        self.assertEqual(replays[0], replays[1])
        self.assertEqual((replays[0].status_code, replays[0].body["reason"]), (200, "DAEMON_SHUTDOWN"))

    def test_wal_is_checkpointed_so_the_database_reopens_cleanly(self):
        async def scenario():
            runtime = self.runtime()
            await runtime.start()
            await runtime.shutdown()

        asyncio.run(scenario())
        wal = Path(f"{self.settings.db_path}-wal")
        self.assertTrue(not wal.exists() or wal.stat().st_size == 0)
        db = Database(self.settings.db_path)
        db.open()
        db.close()


class TaskAndChildShutdownTests(RuntimeTestCase):
    def test_a_task_that_ignores_cancellation_is_reported_within_the_deadline(self):
        stop = False

        async def stubborn():
            while not stop:
                try:
                    await asyncio.sleep(0.05)
                except asyncio.CancelledError:
                    continue

        async def scenario():
            nonlocal stop
            runtime = self.runtime(shutdown_deadline=3.0)
            runtime.lifecycle.spawn(stubborn(), name="stubborn")
            started = time.monotonic()
            with self.assertLogs("netpulse.runtime", "ERROR"):
                report = await runtime.shutdown()
            elapsed = time.monotonic() - started
            stop = True
            await asyncio.sleep(0.2)
            return report, elapsed

        report, elapsed = asyncio.run(scenario())
        self.assertFalse(report.clean)
        self.assertTrue(any("stubborn" in e for e in report.errors), report.errors)
        self.assertLess(elapsed, 4.0)

    def test_owned_child_processes_are_terminated_and_reaped(self):
        async def scenario():
            runtime = self.runtime()
            child = await asyncio.create_subprocess_exec(sys.executable, "-c", "import time; time.sleep(120)")
            runtime.lifecycle.register_child(child)
            report = await runtime.shutdown()
            return report, child

        report, child = asyncio.run(scenario())
        self.assertTrue(report.clean, report.errors)
        self.assertIsNotNone(child.returncode, "child must have been reaped")

    def test_background_work_is_refused_once_draining(self):
        async def scenario():
            runtime = self.runtime()
            runtime.lifecycle.begin_draining()
            from netpulse.core.lifecycle import DrainingError

            async def work():
                pass

            with self.assertRaises(DrainingError):
                runtime.lifecycle.spawn(work(), name="late")

        asyncio.run(scenario())


class ShutdownContractTests(RuntimeTestCase):
    def test_shutdown_after_monotonic_regression_closes_database(self):
        from support import ManualClock
        from netpulse.core.clock import MonotonicRegressionError

        async def scenario():
            clock = ManualClock()
            runtime = self.runtime(clock=clock)
            await runtime.start()
            clock.mono -= 10
            with self.assertLogs("netpulse.core.clock", "CRITICAL"):
                with self.assertRaises(MonotonicRegressionError):
                    runtime.guard.monotonic()
            report = await runtime.shutdown()
            return runtime, report

        runtime, report = asyncio.run(scenario())
        self.assertTrue(runtime.lifecycle.draining)
        self.assertFalse(runtime.db.is_open)
        self.assertTrue(report.clean, report.errors)

    def test_shutdown_is_idempotent_and_concurrent_calls_share_one_run(self):
        async def scenario():
            runtime = self.runtime()
            await runtime.start()
            with self.assertLogs("netpulse.runtime", "INFO") as logs:
                first, second = await asyncio.gather(runtime.shutdown(), runtime.shutdown())
                third = await runtime.shutdown()
            return first, second, third, logs

        first, second, third, logs = asyncio.run(scenario())
        self.assertIs(first, second)
        self.assertIs(first, third)
        finished = [r for r in logs.records if getattr(r, "event", "") == "shutdown_finished"]
        self.assertEqual(len(finished), 1)

    def test_shutdown_completes_within_ten_seconds(self):
        async def scenario():
            runtime = self.runtime()
            await runtime.start()
            return await runtime.shutdown()

        report = asyncio.run(scenario())
        self.assertLess(report.duration_seconds, 10.0)
        self.assertTrue(report.clean)

    def test_fail_safe_request_stops_admission_and_asks_the_server_to_exit(self):
        runtime = self.runtime()
        called = []
        runtime.on_exit_requested = lambda: called.append(True)
        runtime.request_shutdown()
        self.assertTrue(runtime.lifecycle.draining)
        self.assertEqual(called, [True])

    def test_default_guard_trips_the_fail_safe_on_monotonic_regression(self):
        from support import ManualClock
        from netpulse.core.clock import ClockGuard, MonotonicRegressionError

        runtime = self.runtime()
        clock = ManualClock()
        guard = ClockGuard(clock, on_critical=runtime.request_shutdown)
        guard.monotonic()
        clock.mono -= 10
        with self.assertLogs("netpulse.core.clock", "CRITICAL"):
            with self.assertRaises(MonotonicRegressionError):
                guard.monotonic()
        self.assertTrue(runtime.lifecycle.draining)


def ws_router(runtime) -> APIRouter:
    router = APIRouter()

    @router.websocket("/ws/probe")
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

    return router


class LifespanIntegrationTests(unittest.TestCase):
    def test_http_requests_get_503_while_draining_and_websockets_see_server_shutdown(self):
        runner = FakeJobRunner(hold=True)
        fixture = RuntimeFixture(runner=runner)
        self.addCleanup(fixture.close)
        fixture.app.include_router(ws_router(fixture.runtime))
        token_query = f"?token={AUTH['X-NetPulse-Token']}"
        with fixture.client() as client:
            self.assertEqual(client.post(ENDPOINT, headers={**AUTH, "Idempotency-Key": K1}).status_code, 202)
            self.assertTrue(runner.started.wait(5))
            with client.websocket_connect(
                f"/ws/probe{token_query}", headers={"Host": "127.0.0.1:8080"}
            ) as ws:
                client.portal.call(fixture.runtime.shutdown)
                frame = json.loads(ws.receive_text())
                self.assertEqual(frame["type"], "SERVER_SHUTDOWN")
                with self.assertRaises(WebSocketDisconnect) as closed:
                    ws.receive_text()
                self.assertEqual(closed.exception.code, 1001)

            during = client.get("/api/openapi.json", headers=AUTH)
            self.assertEqual(during.status_code, 503)
            self.assertEqual(during.json()["error"]["code"], "SERVER_SHUTTING_DOWN")
            self.assertIn("trace_id", during.json()["error"])
            with self.assertRaises(WebSocketDisconnect):
                with client.websocket_connect(
                    f"/ws/probe{token_query}", headers={"Host": "127.0.0.1:8080"}
                ):
                    pass
        self.assertTrue(fixture.runtime.shutdown_report.clean)
        self.assertEqual(fixture.job_rows()[0]["job_status"], "FAILED")
        self.assertIn("DAEMON_SHUTDOWN", fixture.job_rows()[0]["response_json"])

    def test_startup_failure_still_releases_resources(self):
        fixture = RuntimeFixture()
        self.addCleanup(fixture.close)

        async def boom():
            raise RuntimeError("cannot open")

        with mock.patch.object(fixture.runtime.db, "open", side_effect=RuntimeError("cannot open")):
            with self.assertRaises(RuntimeError):
                with fixture.client():
                    pass
        self.assertTrue(fixture.runtime.lifecycle.draining)
        self.assertIsNotNone(fixture.runtime.shutdown_report)


if __name__ == "__main__":
    unittest.main()

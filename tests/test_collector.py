import asyncio
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from diag_support import OUTAGE_TICK, make_observation
from support import ManualClock

from netpulse.core.enums import SystemState
from netpulse.core.config import Settings
from netpulse.diagnostics.collector import DiagnosticCollector
from netpulse.diagnostics.events import FaultOpened
from netpulse.core.enums import ConfidenceLevel, FaultCode
from netpulse.diagnostics.probers import ProbeDrivers, ProbeRunner, ProbeTargets
from netpulse.runtime import Runtime
from netpulse.storage.database import Database
from netpulse.storage.metrics_store import EventStore, MetricsStore
from netpulse.storage.ring_buffer import RingBuffer
from test_probers import FakeSleep, Scripted


class CollectorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Database(Path(self.tmp.name) / "netpulse.db")
        self.db.open()
        self.addCleanup(self.db.close)
        self.ring = RingBuffer()
        self.store = EventStore(self.db, MetricsStore(self.db))
        self.failures = []
        self.collector = DiagnosticCollector(
            self.ring, self.store, on_failure=lambda: self.failures.append(True)
        )
        self.clock = ManualClock()

    def rows(self):
        with self.db.read() as conn:
            return conn.execute("SELECT * FROM anomaly_events").fetchall()

    async def observations(self, pattern):
        for symbol in pattern:
            yield make_observation(self.clock, **(OUTAGE_TICK if symbol == "F" else {}))
            self.clock.advance(1)

    async def test_gate_one_transient_writes_no_fault_row(self):
        first_two = asyncio.Event()
        continue_probing = asyncio.Event()

        async def stream():
            async for observation in self.observations("FF"):
                yield observation
            first_two.set()
            await continue_probing.wait()
            async for observation in self.observations("..."):
                yield observation

        task = asyncio.create_task(self.collector.run(stream()))
        await asyncio.wait_for(first_two.wait(), 2)
        self.assertEqual(self.collector.engine.state, SystemState.SUSPECT)
        self.assertEqual(self.rows(), [])
        continue_probing.set()
        await asyncio.wait_for(task, 2)
        self.assertEqual(len(self.ring), 5)
        self.assertEqual(self.rows(), [])
        self.assertEqual(self.collector.transient_count, 1)

    async def test_gate_one_fault_is_opened_and_resolved_in_database(self):
        await self.collector.run(self.observations("FFFF.F" + "." * 10))
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["fault_code"], "ISP_OUTAGE")
        self.assertEqual(json.loads(row["evidence_json"])["schema_version"], 1)
        self.assertIsNotNone(row["end_time"])
        self.assertEqual((row["duration_ms"], row["duration_sec"]), (6000, 6))
        self.assertEqual(self.collector.engine.state, SystemState.HEALTHY)
        self.assertEqual(len(self.ring), 16)
        self.assertEqual(self.failures, [])

    async def test_persistence_failure_stops_collection_and_requests_shutdown(self):
        with mock.patch.object(self.store, "open_event", side_effect=OSError("disk failure")):
            with self.assertLogs("netpulse.diagnostics.collector", "ERROR"):
                with self.assertRaisesRegex(OSError, "disk failure"):
                    await self.collector.run(self.observations("FFFFFF"))
        self.assertEqual(self.failures, [True])

    async def test_queue_overflow_fails_closed_instead_of_dropping_events(self):
        collector = DiagnosticCollector(
            self.ring, self.store, on_failure=lambda: self.failures.append(True), queue_size=1
        )
        opened = [
            FaultOpened(code, ConfidenceLevel.HIGH, self.clock.utc_now(), {}, "fault")
            for code in (FaultCode.ISP_OUTAGE, FaultCode.DNS_FAILURE)
        ]
        with mock.patch.object(collector.engine, "observe", return_value=opened):
            with self.assertLogs("netpulse.diagnostics.collector", "ERROR"):
                with self.assertRaisesRegex(RuntimeError, "queue is full"):
                    await collector.run(self.observations("."))
        self.assertEqual(self.failures, [True])
        self.assertEqual(self.rows(), [])
        self.assertEqual(len(self.ring), 0)

    async def test_cancel_drains_pending_event_write(self):
        started = threading.Event()
        release = threading.Event()
        original = self.store.open_event

        def delayed(**kwargs):
            started.set()
            if not release.wait(5):
                raise TimeoutError("test did not release event write")
            return original(**kwargs)

        async def stream():
            async for observation in self.observations("FFFFFF"):
                yield observation
            await asyncio.Event().wait()

        with mock.patch.object(self.store, "open_event", side_effect=delayed):
            task = asyncio.create_task(self.collector.run(stream()))
            self.assertTrue(await asyncio.to_thread(started.wait, 2))
            task.cancel()
            await asyncio.sleep(0)
            self.assertFalse(task.done())
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(task, 2)
        self.assertEqual(len(self.rows()), 1)
        self.assertEqual(self.failures, [])


class RuntimeCollectorTests(unittest.IsolatedAsyncioTestCase):
    async def test_restart_reports_open_fault_without_inventing_duration(self):
        clock = ManualClock()
        with tempfile.TemporaryDirectory() as directory:
            settings = Settings(data_dir=Path(directory))
            first = Runtime(settings, clock=clock)
            await first.start()
            async def outage():
                for _ in range(6):
                    yield make_observation(clock, **OUTAGE_TICK)
                    clock.advance(1)
            await first.collector.run(outage())
            self.assertTrue((await first.shutdown()).clean)

            second = Runtime(settings, clock=clock)
            with self.assertLogs("netpulse.runtime", "WARNING") as logs:
                await second.start()
            try:
                records = [r for r in logs.records if getattr(r, "event", "") == "interrupted_fault_events"]
                self.assertEqual([r.count for r in records], [1])
                with second.db.read() as conn:
                    row = conn.execute(
                        "SELECT end_time, duration_ms, duration_sec FROM anomaly_events"
                    ).fetchone()
                self.assertEqual(tuple(row), (None, None, None))
            finally:
                self.assertTrue((await second.shutdown()).clean)

    async def test_mock_probe_two_of_five_enters_suspect_without_database_event(self):
        clock = ManualClock()
        paused = asyncio.Event()
        resume = asyncio.Event()
        finished = asyncio.Event()
        pattern = "FF..."
        indices = {"1.1.1.1": 0, "9.9.9.9": 0}

        def ping(host, _timeout):
            if host == "192.168.1.1":
                return 3.0
            index = indices[host]
            indices[host] += 1
            return None if pattern[index] == "F" else 20.0

        runner = ProbeRunner(
            ProbeTargets("192.168.1.1"),
            ProbeDrivers(Scripted(ping), Scripted(lambda *_: None), Scripted(), Scripted()),
            clock,
            sleep=FakeSleep(clock),
        )

        class Source:
            async def observations(self):
                stream = runner.observations()
                try:
                    async for observation in stream:
                        yield observation
                        if len(runtime.ring) == 2:
                            paused.set()
                            await resume.wait()
                        if len(runtime.ring) == len(pattern):
                            finished.set()
                            break
                finally:
                    await stream.aclose()

        with tempfile.TemporaryDirectory() as directory:
            with mock.patch("netpulse.runtime.LiveObservationSource", return_value=Source()):
                runtime = Runtime(Settings(data_dir=Path(directory)), clock=clock, live_collection=True)
            await runtime.start()
            try:
                await asyncio.wait_for(paused.wait(), 2)
                self.assertEqual(runtime.collector.engine.state, SystemState.SUSPECT)
                with runtime.db.read() as conn:
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM anomaly_events").fetchone()[0], 0)
                resume.set()
                await asyncio.wait_for(finished.wait(), 2)
                self.assertEqual(runtime.collector.transient_count, 1)
                with runtime.db.read() as conn:
                    self.assertEqual(conn.execute("SELECT COUNT(*) FROM anomaly_events").fetchone()[0], 0)
            finally:
                report = await runtime.shutdown()
            self.assertTrue(report.clean, report.errors)

    async def test_injected_source_populates_ring_and_persists_fault(self):
        clock = ManualClock()
        finished = asyncio.Event()
        pattern = "FFFF.F" + "." * 10
        indices = {"1.1.1.1": 0, "9.9.9.9": 0}

        def ping(host, _timeout):
            if host == "192.168.1.1":
                return 3.0
            index = indices[host]
            indices[host] += 1
            return None if pattern[index] == "F" else 20.0

        runner = ProbeRunner(
            ProbeTargets("192.168.1.1"),
            ProbeDrivers(Scripted(ping), Scripted(lambda *_: None), Scripted(), Scripted()),
            clock,
            sleep=FakeSleep(clock),
        )

        class Source:
            async def observations(self):
                stream = runner.observations()
                try:
                    async for observation in stream:
                        yield observation
                        if len(runtime.ring) == len(pattern):
                            finished.set()
                            break
                finally:
                    await stream.aclose()

        with tempfile.TemporaryDirectory() as directory:
            runtime = Runtime(Settings(data_dir=Path(directory)), clock=clock, observation_source=Source())
            await runtime.start()
            try:
                await asyncio.wait_for(finished.wait(), 2)
                async def wait_for_collector():
                    while runtime.lifecycle.task_count > 1:
                        await asyncio.sleep(0.001)
                await asyncio.wait_for(wait_for_collector(), 2)
                self.assertEqual(len(runtime.ring), 16)
                with runtime.db.read() as conn:
                    rows = conn.execute("SELECT end_time, duration_ms FROM anomaly_events").fetchall()
                self.assertEqual(len(rows), 1)
                self.assertIsNotNone(rows[0]["end_time"])
                self.assertEqual(rows[0]["duration_ms"], 6000)
            finally:
                report = await runtime.shutdown()
            self.assertTrue(report.clean, report.errors)

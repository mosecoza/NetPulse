import asyncio
import logging
import tempfile
import threading
import time
import unittest
from datetime import datetime
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient

from support import ManualClock

from netpulse.core.clock import ClockGuard
from netpulse.storage.database import Database
from netpulse.storage.metrics_store import MetricsStore
from netpulse.storage.quota import MB, QuotaEnforcer, QuotaPolicy
from netpulse.storage.ring_buffer import RingBuffer, Sample
from netpulse.storage.rollups import MinuteRow
from netpulse.storage.workers import MIN_QUOTA_RETRY_SECONDS, StorageWorkers

DAY = 86_400
T0 = 1_794_441_600  # 2026-11-12T00:00:00Z

SEED_SQL = """
WITH RECURSIVE s(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM s WHERE i < ?)
INSERT INTO ping_agg_1m
SELECT ? + (? + i) * 60, 1.5, 2.5, 3.5, 4.5, 5.5, 6.5, 0.1 FROM s
"""


class QuotaTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db = Database(Path(self._tmp.name) / "netpulse.db")
        self.db.open()
        self.addCleanup(self.db.close)
        self.guard = ClockGuard(ManualClock())

    def seed_rows(self, count, start=T0, offset=0):
        with self.db.write() as conn:
            conn.execute(SEED_SQL, (count - 1, start, offset))

    def checkpoint(self):
        with self.db.write_autocommit() as conn:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def row_count(self, table="ping_agg_1m"):
        with self.db.read() as conn:
            return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]

    def bounds(self):
        with self.db.read() as conn:
            return tuple(conn.execute("SELECT MIN(ts_minute), MAX(ts_minute) FROM ping_agg_1m").fetchone())


class QuotaPolicyTests(unittest.TestCase):
    def test_spec_defaults(self):
        policy = QuotaPolicy()
        self.assertEqual(policy.hard_cap_bytes, 500 * MB)
        self.assertEqual(policy.high_water_bytes, 450 * MB)
        self.assertEqual(policy.low_water_bytes, 420 * MB)
        self.assertEqual((policy.batch_rows, policy.vacuum_pages), (5000, 500))

    def test_invalid_policies(self):
        for kwargs in (
            {"low_water_bytes": 450 * MB},
            {"high_water_bytes": 501 * MB},
            {"low_water_bytes": 0},
            {"batch_rows": 0},
            {"vacuum_pages": 0},
        ):
            with self.assertRaises(ValueError, msg=kwargs):
                QuotaPolicy(**kwargs)


class QuotaEnforcerTests(QuotaTestCase):
    POLICY = QuotaPolicy(hard_cap_bytes=4 * MB, high_water_bytes=3 * MB, low_water_bytes=2 * MB)

    def enforcer(self):
        return QuotaEnforcer(self.db, self.guard, self.POLICY)

    def test_does_nothing_below_the_high_water_mark(self):
        self.seed_rows(5_000)
        self.checkpoint()
        report = self.enforcer().enforce()
        self.assertEqual((report.rows_deleted, report.vacuum_calls), (0, 0))
        self.assertEqual(self.row_count(), 5_000)
        self.assertTrue(report.quota_met)

    def test_prunes_oldest_rows_in_batches_and_shrinks_the_file(self):
        self.seed_rows(60_000)
        self.checkpoint()
        enforcer = self.enforcer()
        self.assertTrue(enforcer.over_high_water())
        before_min, before_max = self.bounds()
        report = enforcer.enforce()
        after_min, after_max = self.bounds()
        self.assertGreater(report.rows_deleted, 0)
        self.assertEqual(report.rows_deleted % self.POLICY.batch_rows, 0)
        self.assertEqual(after_min, before_min + report.rows_deleted * 60)  # oldest removed
        self.assertEqual(after_max, before_max)  # newest retained
        self.assertEqual(self.row_count(), 60_000 - report.rows_deleted)
        self.assertLess(report.size_after_bytes, report.size_before_bytes)
        self.assertLess(report.size_after_bytes, self.POLICY.high_water_bytes)
        self.assertGreater(report.vacuum_calls, 1, "pages are released in bounded chunks")
        self.assertTrue(report.quota_met)
        with self.db.read() as conn:
            self.assertEqual(conn.execute("PRAGMA freelist_count").fetchone()[0], 0)

    def test_wifi_rows_are_pruned_oldest_first_too(self):
        self.seed_rows(30_000)
        with self.db.write() as conn:
            conn.executemany(
                "INSERT INTO wifi_agg_1m VALUES (?, ?, 'ssid', 6, 60, -60, -55, 300)",
                [(T0 + 60 * i, f"aa:bb:cc:dd:ee:{i % 4:02x}") for i in range(20_000)],
            )
        self.checkpoint()
        self.enforcer().enforce()
        remaining = self.row_count("wifi_agg_1m")
        deleted = 20_000 - remaining
        self.assertGreater(deleted, 0)
        self.assertEqual(deleted % self.POLICY.batch_rows, 0)
        if remaining:
            with self.db.read() as conn:
                oldest = conn.execute("SELECT MIN(ts_minute) FROM wifi_agg_1m").fetchone()[0]
            self.assertEqual(oldest, T0 + 60 * deleted)

    def test_reports_unmet_quota_when_nothing_is_prunable(self):
        policy = QuotaPolicy(hard_cap_bytes=400_000, high_water_bytes=300_000, low_water_bytes=200_000)
        with self.db.write() as conn:
            conn.executemany(
                "INSERT INTO anomaly_events (ts_epoch, start_time, fault_code, confidence, evidence_json)"
                " VALUES (?, 't', 'ISP_OUTAGE', 'HIGH', ?)",
                [(T0 + i, "x" * 2000) for i in range(300)],
            )
        self.checkpoint()
        with self.assertLogs("netpulse.storage.quota", "WARNING"):
            report = QuotaEnforcer(self.db, self.guard, policy).enforce()
        self.assertFalse(report.quota_met)
        self.assertEqual(self.row_count("anomaly_events"), 300, "events are never quota-pruned")

    def test_prunes_final_partial_ping_batch_when_quota_remains_unmet(self):
        policy = QuotaPolicy(hard_cap_bytes=400_000, high_water_bytes=300_000, low_water_bytes=200_000)
        self.seed_rows(100)
        with self.db.write() as conn:
            conn.executemany(
                "INSERT INTO anomaly_events (ts_epoch, start_time, fault_code, confidence, evidence_json)"
                " VALUES (?, 't', 'ISP_OUTAGE', 'HIGH', ?)",
                [(T0 + i, "x" * 2000) for i in range(300)],
            )
        self.checkpoint()
        with self.assertLogs("netpulse.storage.quota", "WARNING"):
            report = QuotaEnforcer(self.db, self.guard, policy).enforce()
        self.assertEqual(report.rows_deleted, 100)
        self.assertEqual(self.row_count(), 0)
        self.assertFalse(report.quota_met)

    def test_pruning_is_idempotent_once_under_the_limit(self):
        self.seed_rows(60_000)
        self.checkpoint()
        enforcer = self.enforcer()
        enforcer.enforce()
        second = enforcer.enforce()
        self.assertEqual(second.rows_deleted, 0)


class Gate3QuotaPruningTests(QuotaTestCase):
    """SPEC Phase 1 Gate 3: a 460 MB database prunes below 430 MB in under 5 seconds."""

    TARGET = 460 * MB
    CHUNK = 500_000

    def test_gate3_460mb_prunes_below_430mb_in_under_5_seconds_without_blocking_reads(self):
        # One row per minute, so 460 MB cannot fit in the 30-day window. Timestamps start
        # inside the retention window and extend forward so that only the quota
        # worker, not age-based retention, is under test.
        rows = 0
        while True:
            self.seed_rows(self.CHUNK, offset=rows)
            rows += self.CHUNK
            self.checkpoint()
            if self.db.size_bytes() >= self.TARGET:
                break
        self.assertGreaterEqual(self.db.size_bytes(), self.TARGET)

        guard = ClockGuard(ManualClock())
        enforcer = QuotaEnforcer(self.db, guard)
        worker = StorageWorkers(MetricsStore(self.db), RingBuffer(), enforcer, guard)
        self.assertTrue(enforcer.over_high_water())
        first_before, last_before = self.bounds()

        latencies, errors = [], []
        stop = threading.Event()

        app = FastAPI()

        @app.get("/test/telemetry")
        def telemetry():
            with self.db.read() as conn:
                return [row[0] for row in conn.execute(
                    "SELECT ts_minute FROM ping_agg_1m ORDER BY ts_minute DESC LIMIT 50"
                )]

        def reader(client):
            while not stop.is_set():
                started = time.monotonic()
                try:
                    response = client.get("/test/telemetry")
                    if response.status_code != 200 or len(response.json()) != 50:
                        errors.append(f"unexpected telemetry response: {response.status_code}")
                except Exception as exc:  # noqa: BLE001 - reported by the assertion below
                    errors.append(exc)
                latencies.append(time.monotonic() - started)
                time.sleep(0.005)

        with TestClient(app) as client:
            thread = threading.Thread(target=reader, args=(client,))
            thread.start()
            started = time.monotonic()
            try:
                report = worker.tick().quota
            finally:
                elapsed = time.monotonic() - started
                stop.set()
                thread.join(10)

        self.assertIsNotNone(report, "maintenance worker must run quota pruning")
        self.assertLess(elapsed, 5.0, f"pruning took {elapsed:.2f}s")
        self.assertLess(self.db.size_bytes(), 430 * MB)
        self.assertLess(report.size_after_bytes, 430 * MB)
        self.assertTrue(report.quota_met)
        self.assertFalse(thread.is_alive(), "API reader must stop cleanly")
        self.assertEqual(errors, [], "concurrent API reads must not fail")
        self.assertGreater(len(latencies), 5)
        self.assertLess(max(latencies), 1.0, "concurrent reads must not be blocked")

        first_after, last_after = self.bounds()
        self.assertEqual(first_after, first_before + report.rows_deleted * 60)
        self.assertEqual(last_after, last_before)
        self.assertEqual(self.row_count(), rows - report.rows_deleted)


def local_clock(hour, minute, day=12):
    """A clock whose wall time is the given *local* time (the schedule is in local time)."""
    return ManualClock(wall=datetime(2026, 11, day, hour, minute).astimezone())


class WorkersTestCase(QuotaTestCase):
    def build(self, clock, policy=None):
        self.clock = clock
        self.guard = ClockGuard(clock)
        self.ring = RingBuffer()
        self.metrics = MetricsStore(self.db)
        quota = QuotaEnforcer(self.db, self.guard, policy)
        self.workers = StorageWorkers(self.metrics, self.ring, quota, self.guard)
        return self.workers


class MinuteRollupTests(WorkersTestCase):
    def setUp(self):
        super().setUp()
        self.minute = 1_794_441_600 + 12 * 3600  # 12:00:00Z
        self.build(ManualClock(wall=datetime.fromtimestamp(self.minute + 30, tz=ManualClock().wall.tzinfo)))

    def feed(self, minute, seconds=range(60), rtt=10.0):
        for s in seconds:
            self.ring.append(Sample(minute + s, rtt, rtt * 2))

    def test_current_minute_is_not_rolled_until_it_completes(self):
        self.feed(self.minute)
        self.assertEqual(self.workers.tick().minutes_rolled, 0)
        self.clock.advance(31)  # now 12:01:01
        report = self.workers.tick()
        self.assertEqual(report.minutes_rolled, 1)
        row = self.metrics.get_minute(self.minute)
        self.assertAlmostEqual(row.gw_avg_ms, 10.0)
        self.assertAlmostEqual(row.ext_avg_ms, 20.0)
        self.assertEqual(row.loss_pct, 0.0)

    def test_minutes_are_rolled_once_and_in_order(self):
        for n in range(3):
            self.feed(self.minute + 60 * n, rtt=10.0 + n)
        self.clock.advance(3 * 60)
        self.assertEqual(self.workers.tick().minutes_rolled, 3)
        self.assertEqual(self.workers.tick().minutes_rolled, 0)
        self.assertAlmostEqual(self.metrics.get_minute(self.minute + 120).gw_avg_ms, 12.0)

    def test_gaps_produce_no_rows_and_are_not_interpolated(self):
        self.feed(self.minute)
        self.feed(self.minute + 180)
        self.clock.advance(5 * 60)
        self.assertEqual(self.workers.tick().minutes_rolled, 2)
        self.assertIsNone(self.metrics.get_minute(self.minute + 60))

    def test_empty_ring_after_restart_fabricates_nothing(self):
        self.clock.advance(10 * 60)
        self.assertEqual(self.workers.tick().minutes_rolled, 0)
        with self.db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM ping_agg_1m").fetchone()[0], 0)

    def test_backward_wall_clock_step_does_not_duplicate_or_lose_rows(self):
        self.feed(self.minute)
        self.clock.advance(31)
        self.workers.tick()
        self.clock.step_wall(-300)
        self.assertEqual(self.workers.tick().minutes_rolled, 0)
        self.assertEqual(self.row_count(), 1)

    def test_worker_warns_on_backward_wall_clock_step(self):
        self.workers.tick()
        self.clock.advance(1)
        self.clock.step_wall(-300)
        with self.assertLogs("netpulse.core.clock", "WARNING") as logs:
            self.workers.tick()
        self.assertEqual(logs.records[0].event, "wall_clock_regression")


class ScheduleTests(WorkersTestCase):
    def seed_yesterday(self):
        today = (int(self.clock.wall.timestamp()) // DAY) * DAY
        for i in range(3):
            self.metrics.upsert_minute(
                MinuteRow(today - DAY + 60 * i, 1.0, 10.0, 10.0, 20.0, 20.0, None, 0.0)
            )
        return today - DAY

    def test_daily_rollup_runs_once_per_local_day_after_0200(self):
        self.build(local_clock(1, 59))
        day = self.seed_yesterday()
        self.assertNotIn("daily_rollup", self.workers.tick().ran)
        self.assertIsNone(self.metrics.get_daily(day))
        self.clock.advance(60)  # 02:00 local
        report = self.workers.tick()
        self.assertIn("daily_rollup", report.ran)
        self.assertEqual(report.days_rolled, 1)
        self.assertAlmostEqual(self.metrics.get_daily(day).gw_avg_ms, 10.0)
        self.clock.advance(60)
        self.assertNotIn("daily_rollup", self.workers.tick().ran)
        self.clock.advance(DAY)
        self.assertIn("daily_rollup", self.workers.tick().ran)

    def test_maintenance_runs_once_per_local_day_after_0215(self):
        self.build(local_clock(2, 14))
        self.assertNotIn("maintenance", self.workers.tick().ran)
        self.clock.advance(60)
        report = self.workers.tick()
        self.assertIn("maintenance", report.ran)
        self.assertIsNotNone(report.retention)
        self.assertIsNotNone(report.quota)
        self.clock.advance(60)
        self.assertNotIn("maintenance", self.workers.tick().ran)

    def test_size_over_450mb_triggers_maintenance_with_a_retry_interval(self):
        policy = QuotaPolicy(hard_cap_bytes=4 * MB, high_water_bytes=3 * MB, low_water_bytes=2 * MB)
        self.build(local_clock(12, 0), policy)
        self.seed_rows(60_000, start=int(self.clock.wall.timestamp()))
        self.checkpoint()
        report = self.workers.tick()
        self.assertIn("maintenance", report.ran)
        self.assertGreater(report.quota.rows_deleted, 0)
        self.assertLess(self.db.size_bytes(), policy.high_water_bytes)

        self.seed_rows(60_000, start=int(self.clock.wall.timestamp()), offset=100_000)
        self.checkpoint()
        self.clock.advance(MIN_QUOTA_RETRY_SECONDS - 1)
        self.assertNotIn("maintenance", self.workers.tick().ran, "retry is rate limited")
        self.clock.advance(2)
        self.assertIn("maintenance", self.workers.tick().ran)


class RunLoopTests(WorkersTestCase):
    def test_run_ticks_repeatedly_and_survives_a_failed_tick(self):
        workers = self.build(ManualClock())
        calls = []

        def flaky_tick():
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("transient")

        workers.tick = flaky_tick

        async def sleeper(_):
            if len(calls) >= 3:
                raise asyncio.CancelledError

        with self.assertLogs("netpulse.storage.workers", logging.ERROR):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(workers.run(interval=0, sleep=sleeper))
        self.assertEqual(len(calls), 3)

    def test_run_stops_quietly_when_the_database_is_closed(self):
        workers = self.build(ManualClock())
        self.db.close()
        asyncio.run(workers.run(interval=0, sleep=lambda _: asyncio.sleep(0)))


if __name__ == "__main__":
    unittest.main()

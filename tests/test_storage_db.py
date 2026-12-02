import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

from netpulse.storage.database import Database, DatabaseClosedError
from netpulse.storage.ring_buffer import RingBuffer, Sample
from netpulse.storage.schema import SCHEMA_VERSION

TABLES = {
    "ping_agg_1m", "ping_agg_daily", "wifi_agg_1m", "speed_tests",
    "anomaly_events", "isp_probe_results", "idempotency_keys", "settings",
}


class DatabaseTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.path = Path(self._tmp.name) / "netpulse.db"
        self.db = Database(self.path)
        self.db.open()
        self.addCleanup(self.db.close)


class DatabaseSetupTests(DatabaseTestCase):
    def pragma(self, name):
        with self.db.read() as conn:
            return conn.execute(f"PRAGMA {name}").fetchone()[0]

    def test_spec_pragmas_and_schema(self):
        self.assertEqual(self.pragma("journal_mode"), "wal")
        self.assertEqual(self.pragma("auto_vacuum"), 2)
        self.assertEqual(self.pragma("user_version"), SCHEMA_VERSION)
        with self.db.write() as conn:
            self.assertEqual(conn.execute("PRAGMA synchronous").fetchone()[0], 1)  # NORMAL
            names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertTrue(TABLES <= names)

    def test_job_status_column_is_constrained(self):
        with self.assertRaises(sqlite3.IntegrityError):
            with self.db.write() as conn:
                conn.execute(
                    "INSERT INTO idempotency_keys VALUES ('e','k','r','t','BOGUS',200,'{}',1,2)"
                )

    def test_reopen_is_idempotent_and_keeps_data(self):
        with self.db.write() as conn:
            conn.execute("INSERT INTO settings VALUES ('a','b','2026-01-01T00:00:00Z')")
        self.db.close()
        again = Database(self.path)
        again.open()
        self.addCleanup(again.close)
        with again.read() as conn:
            self.assertEqual(conn.execute("SELECT value FROM settings").fetchone()[0], "b")

    def test_existing_database_is_converted_to_incremental_vacuum(self):
        legacy = Path(self._tmp.name) / "legacy.db"
        raw = sqlite3.connect(legacy)
        raw.execute("CREATE TABLE t (x)")
        raw.commit()
        raw.close()
        db = Database(legacy)
        with self.assertLogs("netpulse.storage.database", "WARNING"):
            db.open()
        self.addCleanup(db.close)
        with db.read() as conn:
            self.assertEqual(conn.execute("PRAGMA auto_vacuum").fetchone()[0], 2)

    def test_newer_schema_version_is_refused(self):
        newer = Path(self._tmp.name) / "newer.db"
        raw = sqlite3.connect(newer)
        raw.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
        raw.close()
        with self.assertRaises(RuntimeError):
            Database(newer).open()


class TransactionTests(DatabaseTestCase):
    def test_failed_commit_rolls_back_and_writer_remains_usable(self):
        with self.db.write() as conn:
            conn.execute("PRAGMA defer_foreign_keys = ON")
            conn.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
            conn.execute("CREATE TABLE child (parent_id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)")
        with self.db.write_autocommit() as conn:
            conn.execute("PRAGMA foreign_keys = ON")
        with self.assertRaises(sqlite3.IntegrityError):
            with self.db.write() as conn:
                conn.execute("INSERT INTO child VALUES (1)")
        with self.db.write() as conn:
            conn.execute("INSERT INTO parent VALUES (1)")
        with self.db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM child").fetchone()[0], 0)

    def count(self):
        with self.db.read() as conn:
            return conn.execute("SELECT COUNT(*) FROM settings").fetchone()[0]

    def test_commit_on_success(self):
        with self.db.write() as conn:
            conn.execute("INSERT INTO settings VALUES ('a','1','t')")
        self.assertEqual(self.count(), 1)

    def test_rollback_on_error_leaves_no_partial_work(self):
        with self.assertRaises(RuntimeError):
            with self.db.write() as conn:
                conn.execute("INSERT INTO settings VALUES ('a','1','t')")
                raise RuntimeError("boom")
        self.assertEqual(self.count(), 0)
        with self.db.write() as conn:  # the writer is usable afterwards
            conn.execute("INSERT INTO settings VALUES ('b','1','t')")
        self.assertEqual(self.count(), 1)

    def test_readers_never_see_uncommitted_rows(self):
        with self.db.write() as conn:
            conn.execute("INSERT INTO settings VALUES ('a','1','t')")
            self.assertEqual(self.count(), 0)
        self.assertEqual(self.count(), 1)

    def test_reader_connections_are_read_only(self):
        with self.db.read() as conn:
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute("INSERT INTO settings VALUES ('a','1','t')")

    def test_concurrent_writers_are_serialized(self):
        errors = []

        def work(worker):
            try:
                for i in range(50):
                    with self.db.write() as conn:
                        conn.execute("INSERT INTO settings VALUES (?, '1', 't')", (f"{worker}-{i}",))
            except Exception as exc:  # noqa: BLE001 - surfaced below
                errors.append(exc)

        threads = [threading.Thread(target=work, args=(n,)) for n in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        self.assertEqual(errors, [])
        self.assertEqual(self.count(), 300)


class CloseTests(DatabaseTestCase):
    def test_close_is_idempotent_and_blocks_further_use(self):
        self.db.close()
        self.db.close()
        self.assertFalse(self.db.is_open)
        with self.assertRaises(DatabaseClosedError):
            with self.db.write():
                pass
        with self.assertRaises(DatabaseClosedError):
            with self.db.read():
                pass

    def test_close_waits_for_inflight_transaction(self):
        entered, release = threading.Event(), threading.Event()
        closed = threading.Event()

        def writer():
            with self.db.write() as conn:
                conn.execute("INSERT INTO settings VALUES ('a','1','t')")
                entered.set()
                release.wait(10)

        def closer():
            self.db.close()
            closed.set()

        w = threading.Thread(target=writer)
        w.start()
        self.assertTrue(entered.wait(5))
        c = threading.Thread(target=closer)
        c.start()
        self.assertFalse(closed.wait(0.3), "close must wait for the open transaction")
        release.set()
        w.join(10)
        c.join(10)
        self.assertTrue(closed.is_set())
        reopened = Database(self.path)
        reopened.open()
        self.addCleanup(reopened.close)
        with reopened.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM settings").fetchone()[0], 1)

    def test_wal_is_checkpointed_and_database_reopens_after_close(self):
        with self.db.write() as conn:
            conn.execute("INSERT INTO settings VALUES ('a','1','t')")
        self.db.close()
        wal = Path(f"{self.path}-wal")
        self.assertTrue(not wal.exists() or wal.stat().st_size == 0)


class RingBufferTests(unittest.TestCase):
    def test_default_capacity_is_one_hour_of_seconds(self):
        self.assertEqual(RingBuffer().capacity, 3600)

    def test_oldest_samples_are_discarded_first(self):
        ring = RingBuffer(capacity=3)
        for t in range(5):
            ring.append(Sample(t, 1.0, 2.0))
        self.assertEqual([s.ts_epoch for s in ring.snapshot()], [2, 3, 4])
        self.assertEqual(len(ring), 3)

    def test_window_is_half_open(self):
        ring = RingBuffer()
        for t in range(10):
            ring.append(Sample(t, 1.0, 2.0))
        self.assertEqual([s.ts_epoch for s in ring.window(3, 6)], [3, 4, 5])

    def test_invalid_capacity(self):
        with self.assertRaises(ValueError):
            RingBuffer(0)

    def test_concurrent_appends_stay_bounded(self):
        ring = RingBuffer(capacity=100)

        def work(base):
            for i in range(1000):
                ring.append(Sample(base + i, 1.0, 1.0))

        threads = [threading.Thread(target=work, args=(n * 10_000,)) for n in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(len(ring), 100)


if __name__ == "__main__":
    unittest.main()

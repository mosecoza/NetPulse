"""500 MB quota enforcement with non-blocking incremental vacuum (SPEC section 5.2)."""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass

from netpulse.core.clock import ClockGuard
from netpulse.storage.database import Database

logger = logging.getLogger(__name__)

MB = 1024 * 1024


@dataclass(frozen=True, slots=True)
class QuotaPolicy:
    hard_cap_bytes: int = 500 * MB
    high_water_bytes: int = 450 * MB
    low_water_bytes: int = 420 * MB
    batch_rows: int = 5_000
    vacuum_pages: int = 500

    def __post_init__(self) -> None:
        if not 0 < self.low_water_bytes < self.high_water_bytes <= self.hard_cap_bytes:
            raise ValueError("require 0 < low < high <= hard cap")
        if self.batch_rows < 1 or self.vacuum_pages < 1:
            raise ValueError("batch sizes must be positive")


@dataclass(frozen=True, slots=True)
class QuotaReport:
    size_before_bytes: int
    size_after_bytes: int
    rows_deleted: int
    vacuum_calls: int
    duration_seconds: float
    quota_met: bool


def _used_bytes(conn: sqlite3.Connection) -> int:
    """Bytes held by live pages, excluding the free list that vacuum will release."""
    page_size = conn.execute("PRAGMA page_size").fetchone()[0]
    pages = conn.execute("PRAGMA page_count").fetchone()[0]
    free = conn.execute("PRAGMA freelist_count").fetchone()[0]
    return (pages - free) * page_size


def _freelist_count(conn: sqlite3.Connection) -> int:
    return conn.execute("PRAGMA freelist_count").fetchone()[0]


class QuotaEnforcer:
    """Deletes the oldest rollup rows in small batches, then returns pages to the OS.

    Every batch and every vacuum step is its own short write, so API readers (WAL) and
    other writers are never held up for the whole operation.
    """

    def __init__(self, db: Database, guard: ClockGuard, policy: QuotaPolicy | None = None) -> None:
        self._db = db
        self._guard = guard
        self.policy = policy or QuotaPolicy()

    def over_high_water(self) -> bool:
        return self._db.size_bytes() > self.policy.high_water_bytes

    def enforce(self) -> QuotaReport:
        started = self._guard.monotonic()
        before = self._db.size_bytes()
        rows_deleted = self._delete_oldest_until_low()
        vacuum_calls = self._release_free_pages()
        self._checkpoint()
        after = self._db.size_bytes()
        quota_met = after <= self.policy.high_water_bytes
        if not quota_met:
            logger.warning(
                "database remains above the high-water mark after pruning",
                extra={"event": "quota_unmet", "size_bytes": after},
            )
        return QuotaReport(
            size_before_bytes=before,
            size_after_bytes=after,
            rows_deleted=rows_deleted,
            vacuum_calls=vacuum_calls,
            duration_seconds=self._guard.elapsed_since(started),
            quota_met=quota_met,
        )

    def _delete_oldest_until_low(self) -> int:
        with self._db.read() as conn:
            if _used_bytes(conn) <= self.policy.high_water_bytes:
                return 0
        deleted = 0
        batch = self.policy.batch_rows
        while True:
            with self._db.write() as conn:
                removed = conn.execute(
                    "DELETE FROM ping_agg_1m WHERE ts_minute <= COALESCE("
                    "(SELECT ts_minute FROM ping_agg_1m ORDER BY ts_minute LIMIT 1 OFFSET ?),"
                    " 9223372036854775807)",
                    (batch - 1,),
                ).rowcount
                removed += conn.execute(
                    "DELETE FROM wifi_agg_1m WHERE rowid IN"
                    " (SELECT rowid FROM wifi_agg_1m ORDER BY ts_minute LIMIT ?)",
                    (batch,),
                ).rowcount
                used = _used_bytes(conn)
            deleted += removed
            if used < self.policy.low_water_bytes:
                return deleted
            if removed == 0:
                logger.warning(
                    "no prunable rollup rows remain", extra={"event": "quota_nothing_to_prune"}
                )
                return deleted

    def _release_free_pages(self) -> int:
        calls = 0
        while True:
            with self._db.write() as conn:
                free = _freelist_count(conn)
                if free == 0:
                    return calls
                # SQLite may reclaim only one page per invocation even when an
                # argument is supplied. Group a bounded number in one transaction.
                for _ in range(min(free, self.policy.vacuum_pages)):
                    conn.execute(f"PRAGMA incremental_vacuum({self.policy.vacuum_pages})")
                    calls += 1
                if _freelist_count(conn) >= free:
                    raise RuntimeError("incremental vacuum did not reclaim free pages")

    def _checkpoint(self) -> None:
        with self._db.write_autocommit() as conn:
            busy, _, _ = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        if busy:
            logger.info("WAL checkpoint deferred by active readers", extra={"event": "checkpoint_busy"})

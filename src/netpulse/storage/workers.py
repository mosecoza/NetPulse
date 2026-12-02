"""Periodic storage workers: minute rollups, daily rollups and retention (SPEC section 5)."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import date, time

from netpulse.core.clock import ClockGuard, MonotonicRegressionError, utc_epoch
from netpulse.storage.database import DatabaseClosedError
from netpulse.storage.metrics_store import MetricsStore, RetentionReport
from netpulse.storage.quota import QuotaEnforcer, QuotaReport
from netpulse.storage.ring_buffer import RingBuffer
from netpulse.storage.rollups import (
    SECONDS_PER_MINUTE,
    aggregate_minute,
    day_bucket,
    minute_bucket,
)

logger = logging.getLogger(__name__)

DAILY_ROLLUP_LOCAL_TIME = time(2, 0)
MAINTENANCE_LOCAL_TIME = time(2, 15)
MIN_QUOTA_RETRY_SECONDS = 300.0


@dataclass(slots=True)
class TickReport:
    minutes_rolled: int = 0
    days_rolled: int = 0
    retention: RetentionReport | None = None
    quota: QuotaReport | None = None
    ran: list[str] = field(default_factory=list)


class StorageWorkers:
    """One tick does all due work; `run` repeats it every interval off the event loop."""

    def __init__(
        self,
        metrics: MetricsStore,
        ring: RingBuffer,
        quota: QuotaEnforcer,
        guard: ClockGuard,
    ) -> None:
        self._metrics = metrics
        self._ring = ring
        self._quota = quota
        self._guard = guard
        self._last_rolled_minute: int | None = None
        self._daily_done: date | None = None
        self._maintenance_done: date | None = None
        self._last_quota_run: float | None = None

    def tick(self) -> TickReport:
        report = TickReport()
        self._guard.check_wall_clock()
        now = self._guard.utc_now()
        now_epoch = utc_epoch(now)
        local = now.astimezone()

        report.minutes_rolled = self._roll_complete_minutes(now_epoch)

        if local.time() >= DAILY_ROLLUP_LOCAL_TIME and self._daily_done != local.date():
            report.days_rolled = self._roll_complete_days(day_bucket(now_epoch))
            self._daily_done = local.date()
            report.ran.append("daily_rollup")

        scheduled = (
            local.time() >= MAINTENANCE_LOCAL_TIME and self._maintenance_done != local.date()
        )
        if scheduled or self._quota_due():
            report.retention = self._metrics.prune_by_age(now_epoch)
            report.quota = self._quota.enforce()
            self._last_quota_run = self._guard.monotonic()
            self._maintenance_done = local.date() if scheduled else self._maintenance_done
            report.ran.append("maintenance")
        return report

    def _quota_due(self) -> bool:
        if not self._quota.over_high_water():
            return False
        last = self._last_quota_run
        return last is None or self._guard.elapsed_since(last) >= MIN_QUOTA_RETRY_SECONDS

    def _roll_complete_minutes(self, now_epoch: int) -> int:
        current_minute = minute_bucket(now_epoch)
        start = (
            0
            if self._last_rolled_minute is None
            else self._last_rolled_minute + SECONDS_PER_MINUTE
        )
        samples = self._ring.window(start, current_minute)
        by_minute: dict[int, list] = {}
        for sample in samples:
            by_minute.setdefault(minute_bucket(sample.ts_epoch), []).append(sample)
        rolled = 0
        for minute in sorted(by_minute):
            row = aggregate_minute(minute, by_minute[minute])
            if row is not None:
                self._metrics.upsert_minute(row)
                rolled += 1
                self._last_rolled_minute = minute
        return rolled

    def _roll_complete_days(self, today_day: int) -> int:
        rolled = 0
        for day in self._metrics.pending_daily_days(today_day):
            if self._metrics.recompute_daily(day) is not None:
                rolled += 1
        return rolled

    async def run(
        self,
        interval: float = 60.0,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        while True:
            try:
                await asyncio.to_thread(self.tick)
            except DatabaseClosedError:
                return
            except MonotonicRegressionError:
                raise
            except Exception:
                logger.exception("storage worker tick failed", extra={"event": "worker_error"})
            await sleep(interval)

"""Dual-clock utilities (SPEC section 11.2).

UTC wall-clock time is used only for persisted and API timestamps. Elapsed time,
timeouts, debounce windows and cooldowns use the monotonic clock exclusively.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Protocol

logger = logging.getLogger(__name__)

WALL_STEP_WARNING_SECONDS = 5.0


class Clock(Protocol):
    def utc_now(self) -> datetime: ...

    def monotonic(self) -> float: ...


class SystemClock:
    def utc_now(self) -> datetime:
        return datetime.now(timezone.utc)

    def monotonic(self) -> float:
        return time.monotonic()


class MonotonicRegressionError(RuntimeError):
    """A monotonic reading moved backwards; no duration can be trusted."""


def format_rfc3339(moment: datetime) -> str:
    """Format an aware datetime as RFC 3339 UTC with second precision (`...Z`)."""
    if moment.tzinfo is None:
        raise ValueError("naive datetime is not allowed")
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_epoch(moment: datetime) -> int:
    if moment.tzinfo is None:
        raise ValueError("naive datetime is not allowed")
    return int(moment.timestamp())


class ClockGuard:
    """Detects wall-clock steps and monotonic regressions.

    A backward wall-clock step larger than the threshold logs a WARNING and changes
    nothing else. A monotonic regression logs CRITICAL once, invokes `on_critical`
    (used to start a fail-safe shutdown) and raises, so no negative or fabricated
    duration is ever produced.
    """

    def __init__(
        self,
        clock: Clock,
        *,
        on_critical: Callable[[], None] | None = None,
        wall_step_threshold: float = WALL_STEP_WARNING_SECONDS,
    ) -> None:
        self._clock = clock
        self._on_critical = on_critical
        self._threshold = wall_step_threshold
        self._lock = threading.Lock()
        self._wall_lock = threading.Lock()
        self._last_mono = clock.monotonic()
        self._ref_mono = self._last_mono
        self._ref_wall = clock.utc_now()
        self._critical = False

    @property
    def critical_tripped(self) -> bool:
        return self._critical

    def utc_now(self) -> datetime:
        return self._clock.utc_now()

    def monotonic(self) -> float:
        """Return a monotonic reading, failing safely if it regressed."""
        with self._lock:
            now = self._clock.monotonic()
            regression = self._last_mono - now
            if regression <= 0:
                self._last_mono = now
        if regression > 0:
            self._fail(f"monotonic clock regressed by {regression:.6f}s")
        return now

    def raw_monotonic(self) -> float:
        """An unchecked reading that never raises.

        Only for the fail-safe shutdown path, which must still run after a regression
        has been detected. It must not be used to compute persisted durations.
        """
        return self._clock.monotonic()

    def elapsed_since(self, start: float) -> float:
        """Seconds elapsed since a prior monotonic reading; never negative."""
        now = self.monotonic()
        if now < start:
            self._fail("computed monotonic delta is negative")
        return now - start

    def check_wall_clock(self) -> float | None:
        """Compare wall-clock and monotonic progress.

        Returns the backward step in seconds (negative) when it exceeds the
        threshold, otherwise None. The reference point advances either way, so each
        step is reported once and elapsed timers are never adjusted.
        """
        with self._wall_lock:
            mono = self.monotonic()
            wall = self._clock.utc_now()
            step = (wall - self._ref_wall).total_seconds() - (mono - self._ref_mono)
            self._ref_wall = wall
            self._ref_mono = mono
        if step < -self._threshold:
            logger.warning(
                "wall clock stepped backward",
                extra={"event": "wall_clock_regression", "step_seconds": round(step, 3)},
            )
            return step
        return None

    def _fail(self, reason: str) -> None:
        with self._lock:
            first = not self._critical
            self._critical = True
        if first:
            logger.critical(reason, extra={"event": "monotonic_regression"})
            if self._on_critical is not None:
                self._on_critical()
        raise MonotonicRegressionError(reason)


class Deadline:
    """A monotonic deadline for timeouts and cooldown windows."""

    def __init__(self, guard: ClockGuard, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("deadline must be non-negative")
        self._guard = guard
        self._start = guard.monotonic()
        self._seconds = seconds

    def remaining(self) -> float:
        return max(0.0, self._seconds - self._guard.elapsed_since(self._start))

    def expired(self) -> bool:
        return self.remaining() <= 0.0

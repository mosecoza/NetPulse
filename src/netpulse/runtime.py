"""Runtime composition: storage, workers, startup reconciliation and graceful shutdown."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, field
from typing import Protocol

from netpulse.core.clock import Clock, ClockGuard, SystemClock, utc_epoch
from netpulse.core.config import Settings
from netpulse.core.enums import JobFailureReason
from netpulse.core.jobs import JobRunner, JobService
from netpulse.core.lifecycle import Lifecycle
from netpulse.diagnostics.collector import DiagnosticCollector
from netpulse.diagnostics.live import LiveObservationSource
from netpulse.diagnostics.observation import Observation
from netpulse.storage.database import Database
from netpulse.storage.idempotency import IdempotencyStore
from netpulse.storage.metrics_store import EventStore, MetricsStore
from netpulse.storage.quota import QuotaEnforcer, QuotaPolicy
from netpulse.storage.ring_buffer import RingBuffer
from netpulse.storage.workers import StorageWorkers

logger = logging.getLogger(__name__)

SHUTDOWN_DEADLINE_SECONDS = 10.0
WEBSOCKET_NOTIFY_SECONDS = 2.0
CHILD_TERMINATE_GRACE_SECONDS = 2.0
PERSIST_RESERVE_SECONDS = 3.0


class ObservationSource(Protocol):
    def observations(self) -> AsyncGenerator[Observation, None]: ...


@dataclass(frozen=True, slots=True)
class ShutdownReport:
    clean: bool
    duration_seconds: float
    errors: tuple[str, ...] = field(default_factory=tuple)


class Runtime:
    def __init__(
        self,
        settings: Settings,
        *,
        clock: Clock | None = None,
        guard: ClockGuard | None = None,
        quota_policy: QuotaPolicy | None = None,
        shutdown_deadline: float = SHUTDOWN_DEADLINE_SECONDS,
        observation_source: ObservationSource | None = None,
        live_collection: bool = False,
    ) -> None:
        if live_collection and observation_source is not None:
            raise ValueError("specify either live_collection or observation_source")
        self.settings = settings
        self.guard = guard or ClockGuard(clock or SystemClock(), on_critical=self.request_shutdown)
        self.lifecycle = Lifecycle(self.guard)
        self.db = Database(settings.db_path)
        self.ring = RingBuffer()
        self.metrics = MetricsStore(self.db)
        self.events = EventStore(self.db, self.metrics)
        self.collector = DiagnosticCollector(self.ring, self.events, on_failure=self.request_shutdown)
        self._observation_source = LiveObservationSource(self.guard) if live_collection else observation_source
        self.idempotency = IdempotencyStore(self.db)
        self.workers = StorageWorkers(
            self.metrics, self.ring, QuotaEnforcer(self.db, self.guard, quota_policy), self.guard
        )
        self.shutdown_report: ShutdownReport | None = None
        self.on_exit_requested: Callable[[], None] | None = None
        self._shutdown_deadline = shutdown_deadline
        self._shutdown_task: asyncio.Future[ShutdownReport] | None = None

    def make_job_service(self, *, endpoint: str, run_kind: str, runner: JobRunner) -> JobService:
        return JobService(
            endpoint=endpoint,
            run_kind=run_kind,
            store=self.idempotency,
            runner=runner,
            guard=self.guard,
            lifecycle=self.lifecycle,
        )

    async def start(self) -> None:
        """Open storage and reconcile interrupted jobs before any request is admitted."""
        await asyncio.to_thread(self.db.open)
        now_epoch = utc_epoch(self.guard.utc_now())
        interrupted = await asyncio.to_thread(
            lambda: self.idempotency.fail_running(
                reason=JobFailureReason.DAEMON_RESTARTED, now_epoch=now_epoch
            )
        )
        for record in interrupted:
            logger.warning(
                "interrupted job reconciled",
                extra={
                    "event": "job_reconciled",
                    "run_id": record.run_id,
                    "trace_id_job": record.trace_id,
                    "reason": JobFailureReason.DAEMON_RESTARTED.value,
                },
            )
        open_events = await asyncio.to_thread(self.events.count_open)
        if open_events:
            logger.warning(
                "previous fault events have unknown end times",
                extra={"event": "interrupted_fault_events", "count": open_events},
            )
        self.lifecycle.spawn(self.workers.run(), name="storage-workers")
        if self._observation_source is not None:
            self.lifecycle.spawn(
                self.collector.run(self._observation_source.observations()),
                name="diagnostic-collector",
            )

    def request_shutdown(self) -> None:
        """Fail-safe path (for example after a monotonic regression): stop admitting work."""
        self.lifecycle.begin_draining()
        if self.on_exit_requested is not None:
            self.on_exit_requested()

    def mark_unclean(self, reason: str) -> None:
        """Record a cleanup failure found after the runtime's own shutdown finished."""
        previous = self.shutdown_report
        errors = (*(previous.errors if previous else ()), reason)
        self.shutdown_report = ShutdownReport(
            clean=False,
            duration_seconds=previous.duration_seconds if previous else 0.0,
            errors=errors,
        )
        logger.error("shutdown incomplete", extra={"event": "shutdown_incomplete", "reason": reason})

    async def shutdown(self) -> ShutdownReport:
        """Idempotent graceful shutdown bounded by a 10 second monotonic deadline."""
        if self._shutdown_task is None:
            self._shutdown_task = asyncio.ensure_future(self._shutdown())
        return await asyncio.shield(self._shutdown_task)

    async def _shutdown(self) -> ShutdownReport:
        errors: list[str] = []
        # The checked monotonic reading raises after a regression, which is exactly when
        # this fail-safe path must still complete, so the deadline uses the raw reading.
        raw = self.guard.raw_monotonic
        started = raw()

        def elapsed() -> float:
            return max(0.0, raw() - started)

        def budget(reserve: float = 0.0) -> float:
            return max(0.0, self._shutdown_deadline - elapsed() - reserve)

        self.lifecycle.begin_draining()
        logger.info("shutdown started", extra={"event": "shutdown_started"})

        async def step(name: str, awaitable) -> object | None:
            try:
                return await awaitable
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                errors.append(f"{name}: {exc!r}")
                logger.exception("shutdown step failed", extra={"event": "shutdown_step_failed", "step": name})
                return None

        await step(
            "websockets",
            self.lifecycle.broadcast_shutdown_and_close(
                min(WEBSOCKET_NOTIFY_SECONDS, budget(PERSIST_RESERVE_SECONDS + 2.0))
            ),
        )
        stuck = await step("tasks", self.lifecycle.cancel_tasks(budget(PERSIST_RESERVE_SECONDS + 1.0)))
        if stuck:
            errors.append(f"tasks still running: {stuck}")
        unreaped = await step(
            "children",
            self.lifecycle.terminate_children(
                min(CHILD_TERMINATE_GRACE_SECONDS, budget(PERSIST_RESERVE_SECONDS))
            ),
        )
        if unreaped:
            errors.append(f"children not reaped: {unreaped}")

        if self.db.is_open:
            now_epoch = utc_epoch(self.guard.utc_now())
            await step(
                "persist-interrupted-jobs",
                asyncio.wait_for(
                    asyncio.to_thread(
                        lambda: self.idempotency.fail_running(
                            reason=JobFailureReason.DAEMON_SHUTDOWN, now_epoch=now_epoch
                        )
                    ),
                    timeout=max(0.1, budget(1.0)),
                ),
            )
            await step(
                "close-database",
                asyncio.wait_for(asyncio.to_thread(self.db.close), timeout=max(0.1, budget())),
            )

        duration = elapsed()
        if budget() <= 0.0:
            errors.append("shutdown deadline expired")
        report = ShutdownReport(clean=not errors, duration_seconds=duration, errors=tuple(errors))
        self.shutdown_report = report
        log = logger.info if report.clean else logger.error
        log(
            "shutdown finished",
            extra={
                "event": "shutdown_finished",
                "clean": report.clean,
                "duration_seconds": round(duration, 3),
                "errors": list(report.errors),
            },
        )
        return report

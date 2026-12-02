"""Job and idempotency domain types, and the job service (SPEC section 7.3)."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any, Protocol

from netpulse.core.clock import ClockGuard, format_rfc3339, utc_epoch
from netpulse.core.enums import JobFailureReason, JobStatus
from netpulse.core.errors import ApiError, ErrorCode
from netpulse.core.ids import new_run_id, new_trace_id
from netpulse.core.lifecycle import Lifecycle
from netpulse.core.trace import current_trace_id

logger = logging.getLogger(__name__)

TERMINAL_TTL_SECONDS = 900
TERMINAL_STATUSES = frozenset({JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.DEFERRED})


@dataclass(frozen=True, slots=True)
class JobRecord:
    endpoint: str
    key: str
    run_id: str
    trace_id: str
    status: JobStatus
    status_code: int
    response: dict[str, Any]
    created_epoch: int
    expires_epoch: int


class ReserveOutcome(StrEnum):
    STARTED = "STARTED"
    REPLAY = "REPLAY"
    CONFLICT = "CONFLICT"


@dataclass(frozen=True, slots=True)
class ReserveResult:
    """STARTED: the new record. REPLAY: the stored record. CONFLICT: the active record."""

    outcome: ReserveOutcome
    record: JobRecord


class JobStore(Protocol):
    def reserve(
        self,
        *,
        endpoint: str,
        key: str | None,
        run_id: str,
        trace_id: str,
        initial_response: Mapping[str, Any],
        now_epoch: int,
    ) -> ReserveResult: ...

    def complete(
        self,
        *,
        endpoint: str,
        key: str,
        status: JobStatus,
        response: Mapping[str, Any],
        now_epoch: int,
    ) -> bool: ...

    def fail_running(self, *, reason: JobFailureReason, now_epoch: int) -> list[JobRecord]: ...


@dataclass(frozen=True, slots=True)
class JobContext:
    run_id: str
    trace_id: str
    endpoint: str


@dataclass(frozen=True, slots=True)
class JobOutcome:
    status: JobStatus
    reason: str | None = None
    extra: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.status not in TERMINAL_STATUSES:
            raise ValueError("a job outcome must be COMPLETED, FAILED or DEFERRED")


class JobRunner(Protocol):
    async def run(self, ctx: JobContext) -> JobOutcome: ...


@dataclass(frozen=True, slots=True)
class JobResponse:
    status_code: int
    body: dict[str, Any]


def terminal_response(
    run_id: str,
    trace_id: str,
    status: JobStatus,
    reason: str | None = None,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = dict(extra or {})
    body.update({"run_id": run_id, "trace_id": trace_id, "status": status.value})
    if reason is not None:
        body["reason"] = reason
    return body


class JobService:
    """Admits, runs and records keyed jobs for one trigger endpoint."""

    def __init__(
        self,
        *,
        endpoint: str,
        run_kind: str,
        store: JobStore,
        runner: JobRunner,
        guard: ClockGuard,
        lifecycle: Lifecycle,
    ) -> None:
        self._endpoint = endpoint
        self._run_kind = run_kind
        self._store = store
        self._runner = runner
        self._guard = guard
        self._lifecycle = lifecycle

    @property
    def endpoint(self) -> str:
        return self._endpoint

    async def submit(
        self,
        key: str | None,
        initial_extra: Mapping[str, Any] | None = None,
    ) -> JobResponse:
        self._reject_if_draining()
        trace_id = current_trace_id() or new_trace_id()
        now_epoch = utc_epoch(self._guard.utc_now())
        run_id = new_run_id(self._run_kind)
        initial: dict[str, Any] = dict(initial_extra or {})
        initial.update(
            {
                "run_id": run_id,
                "trace_id": trace_id,
                "status": JobStatus.RUNNING.value,
                "created_at": format_rfc3339(self._guard.utc_now()),
            }
        )
        result = await asyncio.to_thread(
            lambda: self._store.reserve(
                endpoint=self._endpoint,
                key=key,
                run_id=run_id,
                trace_id=trace_id,
                initial_response=initial,
                now_epoch=now_epoch,
            )
        )
        record = result.record
        if result.outcome is ReserveOutcome.REPLAY:
            logger.info("job replayed", extra={"event": "job_replayed", "run_id": record.run_id})
            return JobResponse(record.status_code, record.response)
        if result.outcome is ReserveOutcome.CONFLICT:
            raise ApiError(
                409,
                ErrorCode.JOB_ALREADY_RUNNING,
                "A job is currently in progress.",
                {
                    "active_run_id": record.run_id,
                    "started_at": format_rfc3339(
                        datetime.fromtimestamp(record.created_epoch, timezone.utc)
                    ),
                },
            )
        if self._lifecycle.draining:
            await self._finish(record, JobOutcome(JobStatus.FAILED, JobFailureReason.DAEMON_SHUTDOWN))
            self._reject_if_draining()
        self._lifecycle.spawn(self._execute(record), name=f"job-{record.run_id}")
        return JobResponse(202, initial)

    def _reject_if_draining(self) -> None:
        if self._lifecycle.draining:
            raise ApiError(
                503, ErrorCode.SERVER_SHUTTING_DOWN, "The daemon is shutting down."
            )

    async def _execute(self, record: JobRecord) -> None:
        ctx = JobContext(record.run_id, record.trace_id, record.endpoint)
        logger.info("job started", extra={"event": "job_started", "run_id": record.run_id})
        try:
            outcome = await self._runner.run(ctx)
            if not isinstance(outcome, JobOutcome):
                raise TypeError(f"runner returned {type(outcome).__name__}, not JobOutcome")
        except asyncio.CancelledError:
            task = asyncio.current_task()
            if task is not None and task.cancelling() > 0:
                logger.info("job cancelled", extra={"event": "job_cancelled", "run_id": record.run_id})
                raise
            # The runner raised CancelledError by itself; nobody asked us to stop.
            logger.error("job cancelled itself", extra={"event": "job_failed", "run_id": record.run_id})
            outcome = JobOutcome(JobStatus.FAILED, JobFailureReason.INTERNAL_ERROR)
        except Exception:
            logger.exception("job crashed", extra={"event": "job_failed", "run_id": record.run_id})
            outcome = JobOutcome(JobStatus.FAILED, JobFailureReason.INTERNAL_ERROR)
        await self._finish(record, outcome)

    async def _finish(self, record: JobRecord, outcome: JobOutcome) -> None:
        """Persist the terminal state. A record must never be left RUNNING by a bad outcome."""
        try:
            stored = await self._complete(record, outcome)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "job result could not be stored", extra={"event": "job_store_failed", "run_id": record.run_id}
            )
            fallback = JobOutcome(JobStatus.FAILED, JobFailureReason.INTERNAL_ERROR)
            try:
                stored = await self._complete(record, fallback)
                outcome = fallback
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.critical(
                    "job left RUNNING: storage unavailable",
                    extra={"event": "job_stuck", "run_id": record.run_id},
                    exc_info=True,
                )
                self._lifecycle.begin_draining()
                return
        logger.info(
            "job finished",
            extra={
                "event": "job_finished",
                "run_id": record.run_id,
                "status": outcome.status.value,
                "recorded": stored,
            },
        )

    async def _complete(self, record: JobRecord, outcome: JobOutcome) -> bool:
        body = terminal_response(
            record.run_id, record.trace_id, outcome.status, outcome.reason, outcome.extra
        )
        now_epoch = utc_epoch(self._guard.utc_now())
        return await asyncio.to_thread(
            lambda: self._store.complete(
                endpoint=record.endpoint,
                key=record.key,
                status=outcome.status,
                response=body,
                now_epoch=now_epoch,
            )
        )
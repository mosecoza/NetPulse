"""SQLite-backed idempotency store (SPEC section 7.3)."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping
from typing import Any

from netpulse.core.enums import JobFailureReason, JobStatus
from netpulse.core.jobs import (
    TERMINAL_STATUSES,
    TERMINAL_TTL_SECONDS,
    JobRecord,
    ReserveOutcome,
    ReserveResult,
    terminal_response,
)
from netpulse.storage.database import Database

KEYLESS_PREFIX = "keyless:"


def _record(row: sqlite3.Row) -> JobRecord:
    return JobRecord(
        endpoint=row["endpoint"],
        key=row["idem_key"],
        run_id=row["run_id"],
        trace_id=row["trace_id"],
        status=JobStatus(row["job_status"]),
        status_code=row["status_code"],
        response=json.loads(row["response_json"]),
        created_epoch=row["created_epoch"],
        expires_epoch=row["expires_epoch"],
    )


class IdempotencyStore:
    """Every state change is one transaction, so concurrent callers cannot both start a job."""

    def __init__(self, db: Database) -> None:
        self._db = db

    def reserve(
        self,
        *,
        endpoint: str,
        key: str | None,
        run_id: str,
        trace_id: str,
        initial_response: Mapping[str, Any],
        now_epoch: int,
    ) -> ReserveResult:
        """Atomically replay, reject, or reserve a key and the endpoint's single job slot.

        Requests without a key still take the slot and are persisted under a synthetic
        key so they are reconciled after a restart like any other job.
        """
        stored_key = key if key is not None else f"{KEYLESS_PREFIX}{run_id}"
        with self._db.write() as conn:
            if key is not None:
                row = conn.execute(
                    "SELECT * FROM idempotency_keys WHERE endpoint = ? AND idem_key = ?",
                    (endpoint, key),
                ).fetchone()
                if row is not None:
                    existing = _record(row)
                    if existing.status is JobStatus.RUNNING or existing.expires_epoch > now_epoch:
                        return ReserveResult(ReserveOutcome.REPLAY, existing)
                    conn.execute(
                        "DELETE FROM idempotency_keys WHERE endpoint = ? AND idem_key = ?",
                        (endpoint, key),
                    )
            active = conn.execute(
                "SELECT * FROM idempotency_keys WHERE endpoint = ? AND job_status = 'RUNNING'"
                " ORDER BY created_epoch LIMIT 1",
                (endpoint,),
            ).fetchone()
            if active is not None:
                return ReserveResult(ReserveOutcome.CONFLICT, _record(active))
            record = JobRecord(
                endpoint=endpoint,
                key=stored_key,
                run_id=run_id,
                trace_id=trace_id,
                status=JobStatus.RUNNING,
                status_code=202,
                response=dict(initial_response),
                created_epoch=now_epoch,
                expires_epoch=now_epoch + TERMINAL_TTL_SECONDS,
            )
            conn.execute(
                "INSERT INTO idempotency_keys (endpoint, idem_key, run_id, trace_id, job_status,"
                " status_code, response_json, created_epoch, expires_epoch)"
                " VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    record.endpoint,
                    record.key,
                    record.run_id,
                    record.trace_id,
                    record.status.value,
                    record.status_code,
                    json.dumps(record.response, separators=(",", ":")),
                    record.created_epoch,
                    record.expires_epoch,
                ),
            )
            return ReserveResult(ReserveOutcome.STARTED, record)

    def get(self, endpoint: str, key: str) -> JobRecord | None:
        with self._db.read() as conn:
            row = conn.execute(
                "SELECT * FROM idempotency_keys WHERE endpoint = ? AND idem_key = ?",
                (endpoint, key),
            ).fetchone()
        return _record(row) if row else None

    def complete(
        self,
        *,
        endpoint: str,
        key: str,
        status: JobStatus,
        response: Mapping[str, Any],
        now_epoch: int,
    ) -> bool:
        """Move a RUNNING job to a terminal state. False if it was no longer RUNNING."""
        if status not in TERMINAL_STATUSES:
            raise ValueError("completion requires a terminal status")
        with self._db.write() as conn:
            updated = conn.execute(
                "UPDATE idempotency_keys SET job_status = ?, status_code = 200, response_json = ?,"
                " expires_epoch = ? WHERE endpoint = ? AND idem_key = ? AND job_status = 'RUNNING'",
                (
                    status.value,
                    json.dumps(dict(response), separators=(",", ":")),
                    now_epoch + TERMINAL_TTL_SECONDS,
                    endpoint,
                    key,
                ),
            ).rowcount
        return updated == 1

    def fail_running(self, *, reason: JobFailureReason, now_epoch: int) -> list[JobRecord]:
        """Atomically mark every RUNNING job FAILED with `reason` and a cached 200 response."""
        with self._db.write() as conn:
            rows = conn.execute(
                "SELECT * FROM idempotency_keys WHERE job_status = 'RUNNING'"
            ).fetchall()
            failed: list[JobRecord] = []
            for row in rows:
                current = _record(row)
                response = terminal_response(
                    current.run_id, current.trace_id, JobStatus.FAILED, reason.value
                )
                expires = now_epoch + TERMINAL_TTL_SECONDS
                conn.execute(
                    "UPDATE idempotency_keys SET job_status = 'FAILED', status_code = 200,"
                    " response_json = ?, expires_epoch = ? WHERE endpoint = ? AND idem_key = ?",
                    (
                        json.dumps(response, separators=(",", ":")),
                        expires,
                        current.endpoint,
                        current.key,
                    ),
                )
                failed.append(
                    JobRecord(
                        current.endpoint, current.key, current.run_id, current.trace_id,
                        JobStatus.FAILED, 200, response, current.created_epoch, expires,
                    )
                )
        return failed

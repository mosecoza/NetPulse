"""Persistence for rollups, anomaly events and age-based retention (SPEC sections 5.1, 8)."""

from __future__ import annotations

from dataclasses import dataclass

from netpulse.core.clock import format_rfc3339
from netpulse.core.enums import FaultCode
from netpulse.storage.database import Database
from netpulse.storage.rollups import (
    SECONDS_PER_DAY,
    DailyRow,
    MinuteRow,
    aggregate_day,
    day_bucket,
)

MINUTE_RETENTION_DAYS = 30
DAILY_RETENTION_DAYS = 365
EVENT_RETENTION_DAYS = 365

OUTAGE_FAULTS = (
    FaultCode.LOCAL_WIFI_DROP.value,
    FaultCode.ROUTER_HANG.value,
    FaultCode.ISP_OUTAGE.value,
)


@dataclass(frozen=True, slots=True)
class RetentionReport:
    minute_rows: int = 0
    wifi_rows: int = 0
    daily_rows: int = 0
    events: int = 0
    speed_tests: int = 0
    isp_probe_results: int = 0
    idempotency_keys: int = 0

    @property
    def total(self) -> int:
        return (
            self.minute_rows
            + self.wifi_rows
            + self.daily_rows
            + self.events
            + self.speed_tests
            + self.isp_probe_results
            + self.idempotency_keys
        )


class MetricsStore:
    def __init__(self, db: Database) -> None:
        self._db = db

    def upsert_minute(self, row: MinuteRow) -> None:
        with self._db.write() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO ping_agg_1m (ts_minute, gw_min_ms, gw_avg_ms, gw_p95_ms,"
                " ext_avg_ms, ext_p95_ms, dns_avg_ms, loss_pct) VALUES (?,?,?,?,?,?,?,?)",
                (
                    row.ts_minute,
                    row.gw_min_ms,
                    row.gw_avg_ms,
                    row.gw_p95_ms,
                    row.ext_avg_ms,
                    row.ext_p95_ms,
                    row.dns_avg_ms,
                    row.loss_pct,
                ),
            )

    def get_minute(self, ts_minute: int) -> MinuteRow | None:
        with self._db.read() as conn:
            found = conn.execute(
                "SELECT * FROM ping_agg_1m WHERE ts_minute = ?", (ts_minute,)
            ).fetchone()
        return MinuteRow(**dict(found)) if found else None

    def minutes_for_day(self, ts_day: int) -> list[MinuteRow]:
        with self._db.read() as conn:
            rows = conn.execute(
                "SELECT * FROM ping_agg_1m WHERE ts_minute >= ? AND ts_minute < ? ORDER BY ts_minute",
                (ts_day, ts_day + SECONDS_PER_DAY),
            ).fetchall()
        return [MinuteRow(**dict(r)) for r in rows]

    def get_daily(self, ts_day: int) -> DailyRow | None:
        with self._db.read() as conn:
            found = conn.execute(
                "SELECT * FROM ping_agg_daily WHERE ts_day = ?", (ts_day,)
            ).fetchone()
        return DailyRow(**dict(found)) if found else None

    def pending_daily_days(self, today_day: int) -> list[int]:
        """Complete UTC days that have minute rows but no daily row yet."""
        with self._db.read() as conn:
            rows = conn.execute(
                "SELECT DISTINCT ts_minute - ts_minute % ? AS day FROM ping_agg_1m"
                " WHERE ts_minute < ? AND day NOT IN (SELECT ts_day FROM ping_agg_daily)"
                " ORDER BY day",
                (SECONDS_PER_DAY, today_day),
            ).fetchall()
        return [r["day"] for r in rows]

    def outage_seconds_for_day(self, ts_day: int) -> int:
        """Sum duration_sec of resolved outage faults whose start falls on the UTC day."""
        marks = ",".join("?" for _ in OUTAGE_FAULTS)
        with self._db.read() as conn:
            total = conn.execute(
                f"SELECT COALESCE(SUM(duration_sec), 0) FROM anomaly_events"
                f" WHERE fault_code IN ({marks}) AND end_time IS NOT NULL"
                f" AND ts_epoch >= ? AND ts_epoch < ?",
                (*OUTAGE_FAULTS, ts_day, ts_day + SECONDS_PER_DAY),
            ).fetchone()[0]
        return int(total)

    def recompute_daily(self, ts_day: int) -> DailyRow | None:
        """Rebuild one daily bucket. Averages are kept if the minute rows were pruned."""
        minutes = self.minutes_for_day(ts_day)
        outage = self.outage_seconds_for_day(ts_day)
        existing = self.get_daily(ts_day)
        if minutes:
            row = aggregate_day(ts_day, minutes, outage)
        elif existing is not None:
            row = DailyRow(
                ts_day, existing.gw_avg_ms, existing.ext_avg_ms, existing.ext_p95_ms,
                existing.loss_pct, outage,
            )
        elif outage:
            row = DailyRow(ts_day, None, None, None, None, outage)
        else:
            return None
        with self._db.write() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO ping_agg_daily (ts_day, gw_avg_ms, ext_avg_ms, ext_p95_ms,"
                " loss_pct, total_outage_sec) VALUES (?,?,?,?,?,?)",
                (row.ts_day, row.gw_avg_ms, row.ext_avg_ms, row.ext_p95_ms, row.loss_pct,
                 row.total_outage_sec),
            )
        return row

    def refresh_daily_outage(self, ts_day: int) -> bool:
        """Update only total_outage_sec on an existing daily row.

        Resolving an event never creates or rebuilds a bucket: the current UTC day is
        still accumulating minutes, and the scheduled rollup builds each day once it is
        complete. Returns False when no daily row exists yet.
        """
        with self._db.write() as conn:
            marks = ",".join("?" for _ in OUTAGE_FAULTS)
            outage = conn.execute(
                f"SELECT COALESCE(SUM(duration_sec), 0) FROM anomaly_events"
                f" WHERE fault_code IN ({marks}) AND end_time IS NOT NULL"
                f" AND ts_epoch >= ? AND ts_epoch < ?",
                (*OUTAGE_FAULTS, ts_day, ts_day + SECONDS_PER_DAY),
            ).fetchone()[0]
            updated = conn.execute(
                "UPDATE ping_agg_daily SET total_outage_sec = ? WHERE ts_day = ?",
                (outage, ts_day),
            ).rowcount
        return updated == 1

    def prune_by_age(self, now_epoch: int) -> RetentionReport:
        """Delete rows whose bucket timestamps are older than their retention limit."""
        day = SECONDS_PER_DAY
        counts: dict[str, int] = {}
        plan = (
            ("minute_rows", "ping_agg_1m", "ts_minute", MINUTE_RETENTION_DAYS),
            ("wifi_rows", "wifi_agg_1m", "ts_minute", MINUTE_RETENTION_DAYS),
            ("daily_rows", "ping_agg_daily", "ts_day", DAILY_RETENTION_DAYS),
            ("events", "anomaly_events", "ts_epoch", EVENT_RETENTION_DAYS),
            ("speed_tests", "speed_tests", "ts_epoch", EVENT_RETENTION_DAYS),
            ("isp_probe_results", "isp_probe_results", "ts_epoch", EVENT_RETENTION_DAYS),
        )
        with self._db.write() as conn:
            for key, table, column, days in plan:
                cutoff = now_epoch - days * day
                counts[key] = conn.execute(
                    f"DELETE FROM {table} WHERE {column} < ?", (cutoff,)
                ).rowcount
            counts["idempotency_keys"] = conn.execute(
                "DELETE FROM idempotency_keys WHERE job_status != 'RUNNING' AND expires_epoch <= ?",
                (now_epoch,),
            ).rowcount
        return RetentionReport(**counts)


class EventStore:
    """anomaly_events persistence. ts_epoch holds the fault start for pagination and rollups."""

    def __init__(self, db: Database, metrics: MetricsStore) -> None:
        self._db = db
        self._metrics = metrics

    def count_open(self) -> int:
        with self._db.read() as conn:
            return int(conn.execute(
                "SELECT COUNT(*) FROM anomaly_events WHERE end_time IS NULL"
            ).fetchone()[0])

    def open_event(
        self,
        *,
        fault_code: FaultCode,
        confidence: str,
        start_time,
        evidence_json: str,
        summary: str | None,
    ) -> int:
        with self._db.write() as conn:
            cursor = conn.execute(
                "INSERT INTO anomaly_events (ts_epoch, start_time, fault_code, confidence,"
                " evidence_json, summary) VALUES (?,?,?,?,?,?)",
                (
                    int(start_time.timestamp()),
                    format_rfc3339(start_time),
                    fault_code.value,
                    confidence,
                    evidence_json,
                    summary,
                ),
            )
            return int(cursor.lastrowid)

    def close_event(self, event_id: int, *, end_time, duration_ms: int, duration_sec: int) -> None:
        if duration_ms < 0 or duration_sec < 0:
            raise ValueError("durations must be non-negative")
        with self._db.write() as conn:
            row = conn.execute(
                "UPDATE anomaly_events SET end_time = ?, duration_ms = ?, duration_sec = ?"
                " WHERE id = ? AND end_time IS NULL RETURNING ts_epoch",
                (format_rfc3339(end_time), duration_ms, duration_sec, event_id),
            ).fetchone()
        if row is None:
            raise LookupError(f"no open anomaly event with id {event_id}")
        self._metrics.refresh_daily_outage(day_bucket(row["ts_epoch"]))

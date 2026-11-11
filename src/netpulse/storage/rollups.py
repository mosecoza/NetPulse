"""Pure rollup math (SPEC section 5.1). No I/O."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from statistics import fmean

from netpulse.storage.ring_buffer import Sample

SECONDS_PER_MINUTE = 60
SECONDS_PER_DAY = 86_400


@dataclass(frozen=True, slots=True)
class MinuteRow:
    ts_minute: int
    gw_min_ms: float | None
    gw_avg_ms: float | None
    gw_p95_ms: float | None
    ext_avg_ms: float | None
    ext_p95_ms: float | None
    dns_avg_ms: float | None
    loss_pct: float | None


@dataclass(frozen=True, slots=True)
class DailyRow:
    ts_day: int
    gw_avg_ms: float | None
    ext_avg_ms: float | None
    ext_p95_ms: float | None
    loss_pct: float | None
    total_outage_sec: int


def minute_bucket(ts_epoch: int) -> int:
    return ts_epoch - ts_epoch % SECONDS_PER_MINUTE


def day_bucket(ts_epoch: int) -> int:
    return ts_epoch - ts_epoch % SECONDS_PER_DAY


def nearest_rank_p95(values: Sequence[float]) -> float | None:
    """Nearest-rank 95th percentile: rank = ceil(0.95 * n), computed in integers."""
    if not values:
        return None
    ordered = sorted(values)
    rank = -(-len(ordered) * 95 // 100)
    return ordered[rank - 1]


def _mean(values: Sequence[float]) -> float | None:
    return fmean(values) if values else None


def aggregate_minute(ts_minute: int, samples: Iterable[Sample]) -> MinuteRow | None:
    """Aggregate one UTC minute. Returns None when the minute has no observations."""
    gateway: list[float] = []
    external: list[float] = []
    dns: list[float] = []
    attempts = failures = observed = 0
    for sample in samples:
        if minute_bucket(sample.ts_epoch) != ts_minute:
            continue
        observed += 1
        if sample.gateway_ms is not None:
            gateway.append(sample.gateway_ms)
        if sample.ext_primary_attempted:
            attempts += 1
            if sample.ext_primary_ms is None:
                failures += 1
            else:
                external.append(sample.ext_primary_ms)
        if sample.dns_attempted and sample.dns_ms is not None:
            dns.append(sample.dns_ms)
    if observed == 0:
        return None
    return MinuteRow(
        ts_minute=ts_minute,
        gw_min_ms=min(gateway) if gateway else None,
        gw_avg_ms=_mean(gateway),
        gw_p95_ms=nearest_rank_p95(gateway),
        ext_avg_ms=_mean(external),
        ext_p95_ms=nearest_rank_p95(external),
        dns_avg_ms=_mean(dns),
        loss_pct=failures / attempts * 100.0 if attempts else None,
    )


def aggregate_day(ts_day: int, minutes: Iterable[MinuteRow], total_outage_sec: int) -> DailyRow:
    """Equal-weight daily means of minute values; ext_p95 is the p95 of minute averages."""
    rows = [m for m in minutes if day_bucket(m.ts_minute) == ts_day]
    gw = [m.gw_avg_ms for m in rows if m.gw_avg_ms is not None]
    ext = [m.ext_avg_ms for m in rows if m.ext_avg_ms is not None]
    loss = [m.loss_pct for m in rows if m.loss_pct is not None]
    return DailyRow(
        ts_day=ts_day,
        gw_avg_ms=_mean(gw),
        ext_avg_ms=_mean(ext),
        ext_p95_ms=nearest_rank_p95(ext),
        loss_pct=_mean(loss),
        total_outage_sec=total_outage_sec,
    )

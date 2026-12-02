"""One-second probe tick consumed by the diagnostic engine (SPEC sections 3.2-3.3).

An :class:`Observation` carries a UTC timestamp for persisted fields and a
monotonic reading for every elapsed-time computation. Round-trip times are in
milliseconds and ``None`` means the probe failed or timed out.

Optional OS metrics are never fabricated. ``dns`` is present only on 5 s ticks.
``wifi`` and ``arp_ok`` are ``None`` when the platform cannot supply them (Phase 2
provides them). Rules that need them (LOCAL_WIFI_DROP, ROUTER_HANG) simply cannot
fire without them, so a gateway outage is not classified while they are absent.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timedelta


def _check_rtt(name: str, value: float | None) -> None:
    if value is not None and not (math.isfinite(value) and value >= 0):
        raise ValueError(f"{name} must be a finite, non-negative RTT or None")


@dataclass(frozen=True, slots=True)
class ExternalProbe:
    """Result of probing one external target: ICMP, then TCP:443 on ICMP failure."""

    icmp_rtt_ms: float | None
    tcp_rtt_ms: float | None = None
    tcp_attempted: bool = False

    def __post_init__(self) -> None:
        _check_rtt("icmp_rtt_ms", self.icmp_rtt_ms)
        _check_rtt("tcp_rtt_ms", self.tcp_rtt_ms)
        if self.tcp_rtt_ms is not None and not self.tcp_attempted:
            raise ValueError("a TCP RTT requires tcp_attempted")

    @property
    def rtt_ms(self) -> float | None:
        """Best available round-trip time: ICMP, else the TCP:443 fallback."""
        return self.icmp_rtt_ms if self.icmp_rtt_ms is not None else self.tcp_rtt_ms

    @property
    def reachable(self) -> bool:
        return self.rtt_ms is not None

    @property
    def icmp_failed(self) -> bool:
        return self.icmp_rtt_ms is None

    @property
    def fully_failed(self) -> bool:
        """ICMP failed and the TCP:443 fallback was attempted and failed too."""
        return self.icmp_rtt_ms is None and self.tcp_attempted and self.tcp_rtt_ms is None


@dataclass(frozen=True, slots=True)
class DnsProbe:
    """System DNS and DoH control round-trip times; ``None`` means failure."""

    system_rtt_ms: float | None
    doh_rtt_ms: float | None

    def __post_init__(self) -> None:
        _check_rtt("system_rtt_ms", self.system_rtt_ms)
        _check_rtt("doh_rtt_ms", self.doh_rtt_ms)


@dataclass(frozen=True, slots=True)
class WifiState:
    connected: bool
    rssi_dbm: int | None


@dataclass(frozen=True, slots=True)
class Observation:
    """All probe results for one tick. ``primary`` is 1.1.1.1, ``secondary`` 9.9.9.9."""

    timestamp_utc: datetime
    monotonic: float
    gateway_rtt_ms: float | None
    primary: ExternalProbe
    secondary: ExternalProbe
    dns: DnsProbe | None = None
    wifi: WifiState | None = None
    arp_ok: bool | None = None

    def __post_init__(self) -> None:
        if self.timestamp_utc.utcoffset() != timedelta(0):
            raise ValueError("timestamp_utc must be timezone-aware UTC")
        if not math.isfinite(self.monotonic):
            raise ValueError("monotonic must be finite")
        _check_rtt("gateway_rtt_ms", self.gateway_rtt_ms)

    @property
    def externals(self) -> tuple[ExternalProbe, ExternalProbe]:
        return (self.primary, self.secondary)

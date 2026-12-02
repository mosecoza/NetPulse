"""Test helpers for the diagnostic engine: observation builders and a tick harness."""

from __future__ import annotations

from datetime import datetime

from support import ManualClock

from netpulse.diagnostics.engine import DiagnosticEngine
from netpulse.diagnostics.events import (
    DiagnosticEvent,
    FaultOpened,
    FaultResolved,
    TransientAnomaly,
)
from netpulse.diagnostics.observation import (
    DnsProbe,
    ExternalProbe,
    Observation,
    WifiState,
)

UP = ExternalProbe(icmp_rtt_ms=20.0, tcp_rtt_ms=20.0, tcp_attempted=True)
DOWN = ExternalProbe(icmp_rtt_ms=None, tcp_rtt_ms=None, tcp_attempted=True)
ICMP_ONLY_DOWN = ExternalProbe(icmp_rtt_ms=None, tcp_rtt_ms=25.0, tcp_attempted=True)


def external(rtt_ms: float) -> ExternalProbe:
    return ExternalProbe(icmp_rtt_ms=rtt_ms, tcp_rtt_ms=rtt_ms, tcp_attempted=True)


def dns(system_ok: bool = True, doh_ok: bool = True) -> DnsProbe:
    return DnsProbe(
        system_rtt_ms=30.0 if system_ok else None, doh_rtt_ms=40.0 if doh_ok else None
    )


def wifi(connected: bool = True, rssi_dbm: int | None = -60) -> WifiState:
    return WifiState(connected=connected, rssi_dbm=rssi_dbm)


HEALTHY_TICK: dict[str, object] = {"gateway_rtt_ms": 3.0, "primary": UP, "secondary": UP}
OUTAGE_TICK: dict[str, object] = {"gateway_rtt_ms": 3.0, "primary": DOWN, "secondary": DOWN}


def make_observation(clock: ManualClock, **fields: object) -> Observation:
    values = {**HEALTHY_TICK, **fields}
    return Observation(timestamp_utc=clock.utc_now(), monotonic=clock.monotonic(), **values)  # type: ignore[arg-type]


class Harness:
    """Drives an engine with 1 s ticks on a ManualClock and records every event."""

    def __init__(self, engine: DiagnosticEngine | None = None) -> None:
        self.clock = ManualClock()
        self.engine = engine or DiagnosticEngine()
        self.events: list[DiagnosticEvent] = []
        self.tick_times: list[datetime] = []

    def tick(self, advance: float = 1.0, **fields: object) -> list[DiagnosticEvent]:
        """Observe one tick at the current time, then advance both clocks."""
        obs = make_observation(self.clock, **fields)
        events = self.engine.observe(obs)
        self.tick_times.append(obs.timestamp_utc)
        self.events.extend(events)
        self.clock.advance(advance)
        return events

    def feed(
        self, pattern: str, bad: dict[str, object], good: dict[str, object] | None = None
    ) -> list[DiagnosticEvent]:
        """One tick per character: 'F' uses `bad` fields, anything else uses `good`."""
        emitted: list[DiagnosticEvent] = []
        for symbol in pattern:
            emitted.extend(self.tick(**(bad if symbol == "F" else (good or {}))))
        return emitted

    @property
    def opened(self) -> list[FaultOpened]:
        return [event for event in self.events if isinstance(event, FaultOpened)]

    @property
    def resolved(self) -> list[FaultResolved]:
        return [event for event in self.events if isinstance(event, FaultResolved)]

    @property
    def transients(self) -> list[TransientAnomaly]:
        return [event for event in self.events if isinstance(event, TransientAnomaly)]

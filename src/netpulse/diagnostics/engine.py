"""Diagnostic engine: one independent state machine per fault code (SPEC section 3.1).

The engine is pure and synchronous. It performs no I/O; the caller persists the
returned events off the probe loop.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from netpulse.core.clock import ClockGuard, MonotonicRegressionError
from netpulse.core.enums import FaultCode, SystemState
from netpulse.diagnostics.events import DiagnosticEvent
from netpulse.diagnostics.fault_rules import RULES
from netpulse.diagnostics.fsm import FaultStateMachine
from netpulse.diagnostics.observation import Observation

_SEVERITY = (
    SystemState.ACTIVE_FAULT,
    SystemState.RECOVERING,
    SystemState.SUSPECT,
    SystemState.HEALTHY,
)


class _ObservationClock:
    """A ClockGuard over the observations' own readings, seeded by the first one."""

    def __init__(self, first: Observation, on_critical: Callable[[], None] | None) -> None:
        self._utc = first.timestamp_utc
        self._mono = first.monotonic
        self.guard = ClockGuard(self, on_critical=on_critical)

    def load(self, obs: Observation) -> None:
        self._utc = obs.timestamp_utc
        self._mono = obs.monotonic

    def utc_now(self) -> datetime:
        return self._utc

    def monotonic(self) -> float:
        return self._mono


class DiagnosticEngine:
    """Feeds each tick to every fault machine; overlapping faults stay independent.

    A monotonic regression raises ``MonotonicRegressionError`` before any machine
    sees the tick, so no event and no duration is produced for it. The engine then
    stops accepting observations (SPEC 11.2) and every later call raises. A backward
    wall-clock step is logged by the guard and changes nothing else.
    """

    def __init__(self, *, on_critical: Callable[[], None] | None = None) -> None:
        self._on_critical = on_critical
        self._clock: _ObservationClock | None = None
        self._machines = tuple(FaultStateMachine(rule) for rule in RULES)
        self._previous: Observation | None = None

    @property
    def fault_states(self) -> dict[FaultCode, SystemState]:
        return {machine.rule.code: machine.state for machine in self._machines}

    @property
    def state(self) -> SystemState:
        """Most severe state across machines: ACTIVE_FAULT > RECOVERING > SUSPECT > HEALTHY."""
        states = {machine.state for machine in self._machines}
        return next(state for state in _SEVERITY if state in states)

    def observe(self, obs: Observation) -> list[DiagnosticEvent]:
        guard = self._admit(obs)
        events = [
            event
            for machine in self._machines
            if (event := machine.observe(obs, self._previous, guard)) is not None
        ]
        self._previous = obs
        return events

    def _admit(self, obs: Observation) -> ClockGuard:
        clock = self._clock
        if clock is None:
            clock = self._clock = _ObservationClock(obs, self._on_critical)
        elif clock.guard.critical_tripped:
            raise MonotonicRegressionError("engine stopped after a monotonic regression")
        else:
            clock.load(obs)
        clock.guard.check_wall_clock()
        return clock.guard

"""Per-fault state machine (SPEC section 3.1): pure, synchronous and deterministic.

Lifecycle: HEALTHY -> SUSPECT -> ACTIVE_FAULT -> RECOVERING -> RESOLVED (reported
as an event; the machine is then HEALTHY again).

* SUSPECT starts at the first breaching tick, which anchors the episode. It lapses
  into a TransientAnomaly after ``window - required + 1`` consecutive non-breaching
  ticks: such a run makes N-of-M unreachable for the episode's breaches.
* ACTIVE_FAULT opens once at least ``required`` of the last ``window`` ticks breach
  and the monotonic time since the first breaching tick reaches the minimum
  duration.
* The first healthy tick of ACTIVE_FAULT starts RECOVERING. Any tick that is not
  healthy resets the recovery run and returns to ACTIVE_FAULT without a second
  event; ``recovery_samples`` consecutive healthy ticks resolve the fault.
* A gap between consecutive observations longer than ``MAX_SAMPLE_GAP_S`` (a stall
  or suspend) is a discontinuity: a SUSPECT episode lapses into a TransientAnomaly,
  the windows are dropped, and an ACTIVE_FAULT or RECOVERING fault restarts its
  recovery run. It keeps its original start time, so the reported monotonic duration
  includes the unobserved gap as required by the event timing contract.

Elapsed time comes only from monotonic readings validated by the ClockGuard, never
from UTC subtraction. The guard must currently hold the observation's reading,
which :class:`~netpulse.diagnostics.engine.DiagnosticEngine` guarantees.

Events and evidence are built before any state is committed, so a failure can never
leave a machine in ACTIVE_FAULT without its FaultOpened event.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass

from netpulse.core.clock import ClockGuard
from netpulse.core.enums import SystemState
from netpulse.diagnostics.events import (
    DiagnosticEvent,
    FaultOpened,
    FaultResolved,
    TransientAnomaly,
)
from netpulse.diagnostics.evidence import build_evidence, confidence_for
from netpulse.diagnostics.fault_rules import Assessment, FaultRule
from netpulse.diagnostics.observation import Observation

MAX_SAMPLE_GAP_S = 5.0  # five 1 s probe ticks


@dataclass(slots=True)
class _Episode:
    start: Observation
    quiet: int = 0
    recovery_start: Observation | None = None
    recovery_count: int = 0


class FaultStateMachine:
    def __init__(self, rule: FaultRule) -> None:
        self._rule = rule
        self._state = SystemState.HEALTHY
        self._episode: _Episode | None = None
        self._window: deque[tuple[Observation, bool]] = deque(maxlen=rule.window)

    @property
    def rule(self) -> FaultRule:
        return self._rule

    @property
    def state(self) -> SystemState:
        return self._state

    def observe(
        self, obs: Observation, previous: Observation | None, guard: ClockGuard
    ) -> DiagnosticEvent | None:
        gap_event = None
        if previous is not None and guard.elapsed_since(previous.monotonic) > MAX_SAMPLE_GAP_S:
            gap_event = self._on_gap()
            previous = None
        assessment = self._rule.assess(obs, previous)
        if assessment is None:
            return gap_event
        event = self._step(obs, assessment, guard)
        return gap_event if gap_event is not None else event

    def _on_gap(self) -> DiagnosticEvent | None:
        episode = self._episode
        self._window.clear()
        if episode is None:
            return None
        if self._state is SystemState.SUSPECT:
            self._reset()
            return TransientAnomaly(self._rule.code, episode.start.timestamp_utc)
        episode.recovery_start = None
        episode.recovery_count = 0
        self._state = SystemState.ACTIVE_FAULT
        return None

    def _step(
        self, obs: Observation, assessment: Assessment, guard: ClockGuard
    ) -> DiagnosticEvent | None:
        self._window.append((obs, assessment.breach))
        episode = self._episode
        if episode is None:
            if not assessment.breach:
                return None
            episode = self._episode = _Episode(start=obs)
            self._state = SystemState.SUSPECT
        if self._state is SystemState.SUSPECT:
            return self._on_suspect(episode, assessment, guard)
        if self._state is SystemState.ACTIVE_FAULT and assessment.healthy:
            self._state = SystemState.RECOVERING
        if self._state is SystemState.RECOVERING:
            return self._on_recovering(episode, obs, assessment)
        return None

    def _on_suspect(
        self, episode: _Episode, assessment: Assessment, guard: ClockGuard
    ) -> DiagnosticEvent | None:
        rule = self._rule
        episode.quiet = 0 if assessment.breach else episode.quiet + 1
        if episode.quiet >= rule.window - rule.required + 1:
            self._reset()
            return TransientAnomaly(rule.code, episode.start.timestamp_utc)
        breaching = [obs for obs, breach in self._window if breach]
        elapsed = guard.elapsed_since(episode.start.monotonic)
        if len(breaching) < rule.required or elapsed < rule.min_duration_s:
            return None
        window = [obs for obs, _ in self._window]
        signals = rule.signals(window, breaching, 100.0 * rule.required / rule.window)
        opened = FaultOpened(
            fault_code=rule.code,
            confidence=confidence_for(len(signals)),
            start_time=episode.start.timestamp_utc,
            evidence=build_evidence(signals),
            summary=f"{rule.description} for {int(elapsed + 0.5)}s.",
        )
        self._state = SystemState.ACTIVE_FAULT
        return opened

    def _on_recovering(
        self, episode: _Episode, obs: Observation, assessment: Assessment
    ) -> DiagnosticEvent | None:
        if not assessment.healthy:
            episode.recovery_start = None
            episode.recovery_count = 0
            self._state = SystemState.ACTIVE_FAULT
            return None
        recovery_start = episode.recovery_start or obs
        count = episode.recovery_count + 1
        if count < self._rule.recovery_samples:
            episode.recovery_start = recovery_start
            episode.recovery_count = count
            return None
        # Both readings were validated by the guard, so the delta cannot be negative.
        duration_ms = round((recovery_start.monotonic - episode.start.monotonic) * 1000)
        resolved = FaultResolved(
            fault_code=self._rule.code,
            start_time=episode.start.timestamp_utc,
            end_time=recovery_start.timestamp_utc,
            duration_ms=duration_ms,
            duration_sec=(duration_ms + 500) // 1000,
        )
        self._reset()
        return resolved

    def _reset(self) -> None:
        self._state = SystemState.HEALTHY
        self._episode = None
        self._window.clear()

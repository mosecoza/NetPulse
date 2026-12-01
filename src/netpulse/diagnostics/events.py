"""Events emitted by the diagnostic engine (SPEC section 3.1).

The engine layer persists :class:`FaultOpened` and :class:`FaultResolved`.
:class:`TransientAnomaly` is counted in metrics only and is never persisted.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from netpulse.core.enums import ConfidenceLevel, FaultCode


@dataclass(frozen=True, slots=True)
class FaultOpened:
    fault_code: FaultCode
    confidence: ConfidenceLevel
    start_time: datetime
    evidence: dict[str, Any]
    summary: str


@dataclass(frozen=True, slots=True)
class FaultResolved:
    fault_code: FaultCode
    start_time: datetime
    end_time: datetime
    duration_ms: int
    duration_sec: int


@dataclass(frozen=True, slots=True)
class TransientAnomaly:
    """A breach that cleared before reaching ACTIVE_FAULT; fault_code is its context."""

    fault_code: FaultCode
    start_time: datetime


DiagnosticEvent = FaultOpened | FaultResolved | TransientAnomaly

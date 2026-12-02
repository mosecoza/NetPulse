"""Versioned evidence JSON contract (SPEC sections 3.3, 7.4 and 11.3)."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from netpulse.core.enums import ConfidenceLevel, SignalCode

SCHEMA_VERSION = 1
_SIGNAL_KEYS = frozenset({"code", "observed_value", "threshold", "unit"})


class EvidenceError(ValueError):
    """Evidence does not conform to schema_version 1."""


@dataclass(frozen=True, slots=True)
class Signal:
    code: SignalCode
    observed_value: float
    threshold: float
    unit: str


def confidence_for(signal_count: int) -> ConfidenceLevel:
    """Discrete tier from the number of corroborating signals (SPEC table 3.3)."""
    if signal_count < 1:
        raise ValueError("at least one signal is required")
    if signal_count >= 3:
        return ConfidenceLevel.HIGH
    return ConfidenceLevel.MEDIUM if signal_count == 2 else ConfidenceLevel.LOW


def build_evidence(signals: Sequence[Signal]) -> dict[str, Any]:
    """Build and validate evidence; latency and loss values are rounded to 1 decimal."""
    evidence = {
        "schema_version": SCHEMA_VERSION,
        "signals": [
            {
                "code": signal.code.value,
                "observed_value": round(signal.observed_value, 1),
                "threshold": round(signal.threshold, 1),
                "unit": signal.unit,
            }
            for signal in signals
        ],
    }
    validate_evidence(evidence)
    return evidence


def _is_number(value: object) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def validate_evidence(evidence: object) -> None:
    """Raise :class:`EvidenceError` unless evidence matches the SPEC 7.4 schema exactly."""
    if not isinstance(evidence, dict) or set(evidence) != {"schema_version", "signals"}:
        raise EvidenceError("evidence must contain exactly schema_version and signals")
    version = evidence["schema_version"]
    if isinstance(version, bool) or version != SCHEMA_VERSION:
        raise EvidenceError(f"unsupported schema_version: {version!r}")
    signals = evidence["signals"]
    if not isinstance(signals, list) or not signals:
        raise EvidenceError("signals must be a non-empty list")
    valid_codes = {code.value for code in SignalCode}
    for signal in signals:
        if not isinstance(signal, dict) or set(signal) != _SIGNAL_KEYS:
            raise EvidenceError("signal must contain exactly code, observed_value, threshold, unit")
        if not isinstance(signal["code"], str) or signal["code"] not in valid_codes:
            raise EvidenceError(f"unknown signal code: {signal['code']!r}")
        if not _is_number(signal["observed_value"]) or not _is_number(signal["threshold"]):
            raise EvidenceError("observed_value and threshold must be finite numbers")
        if not isinstance(signal["unit"], str) or not signal["unit"]:
            raise EvidenceError("unit must be a non-empty string")

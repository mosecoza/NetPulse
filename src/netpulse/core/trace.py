"""Trace ID propagation via contextvars (SPEC section 11.1)."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from netpulse.core.ids import is_valid_trace_id, new_trace_id

_trace_id: ContextVar[str | None] = ContextVar("netpulse_trace_id", default=None)


def current_trace_id() -> str | None:
    return _trace_id.get()


def resolve_trace_id(inbound: str | None) -> str:
    """Reuse a valid inbound X-Trace-Id, otherwise generate a new one."""
    if inbound is not None and is_valid_trace_id(inbound):
        return inbound
    return new_trace_id()


@contextmanager
def trace_scope(trace_id: str | None = None) -> Iterator[str]:
    """Bind a trace ID for the enclosed code, including awaited tasks it spawns."""
    value = trace_id if trace_id is not None else new_trace_id()
    if not is_valid_trace_id(value):
        raise ValueError("invalid trace_id")
    token = _trace_id.set(value)
    try:
        yield value
    finally:
        _trace_id.reset(token)

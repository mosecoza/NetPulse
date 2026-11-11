"""In-memory ring buffer of raw 1-second samples (SPEC section 5.1)."""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass

DEFAULT_CAPACITY = 3600


@dataclass(frozen=True, slots=True)
class Sample:
    """One 1-second observation. A None RTT on an attempted probe means it failed."""

    ts_epoch: int
    gateway_ms: float | None
    ext_primary_ms: float | None
    ext_secondary_ms: float | None = None
    dns_ms: float | None = None
    dns_attempted: bool = False
    ext_primary_attempted: bool = True


class RingBuffer:
    """Bounded, thread-safe sample window. Raw samples are never written to disk."""

    def __init__(self, capacity: int = DEFAULT_CAPACITY) -> None:
        if capacity < 1:
            raise ValueError("capacity must be positive")
        self._samples: deque[Sample] = deque(maxlen=capacity)
        self._lock = threading.Lock()

    @property
    def capacity(self) -> int:
        return self._samples.maxlen or 0

    def append(self, sample: Sample) -> None:
        with self._lock:
            self._samples.append(sample)

    def snapshot(self) -> list[Sample]:
        with self._lock:
            return list(self._samples)

    def window(self, start_epoch: int, end_epoch: int) -> list[Sample]:
        """Samples with start_epoch <= ts_epoch < end_epoch, oldest first."""
        with self._lock:
            return [s for s in self._samples if start_epoch <= s.ts_epoch < end_epoch]

    def __len__(self) -> int:
        with self._lock:
            return len(self._samples)

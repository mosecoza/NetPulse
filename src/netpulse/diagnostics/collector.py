"""Connect observations to the in-memory sample window and durable fault events."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator, Callable

from netpulse.core.clock import utc_epoch
from netpulse.core.enums import FaultCode
from netpulse.diagnostics.engine import DiagnosticEngine
from netpulse.diagnostics.events import FaultOpened, FaultResolved, TransientAnomaly
from netpulse.diagnostics.observation import Observation
from netpulse.storage.metrics_store import EventStore
from netpulse.storage.ring_buffer import RingBuffer, Sample

logger = logging.getLogger(__name__)

MAX_PENDING_EVENTS = 256


class DiagnosticCollector:
    """Keep probes non-blocking while serializing fault writes on a bounded queue."""

    def __init__(
        self,
        ring: RingBuffer,
        events: EventStore,
        *,
        on_failure: Callable[[], None],
        queue_size: int = MAX_PENDING_EVENTS,
    ) -> None:
        if queue_size < 1:
            raise ValueError("queue_size must be positive")
        self.engine = DiagnosticEngine(on_critical=on_failure)
        self.transient_count = 0
        self._ring = ring
        self._events = events
        self._on_failure = on_failure
        self._queue: asyncio.Queue[FaultOpened | FaultResolved | None] = asyncio.Queue(queue_size)
        self._open_ids: dict[FaultCode, int] = {}

    async def run(self, observations: AsyncGenerator[Observation, None]) -> None:
        try:
            await self._run(observations)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("diagnostic collector failed", extra={"event": "collector_failed"})
            self._on_failure()
            raise

    async def _run(self, observations: AsyncGenerator[Observation, None]) -> None:
        writer = asyncio.create_task(self._write_events(), name="diagnostic-event-writer")
        next_observation: asyncio.Task[Observation] | None = None
        try:
            while True:
                next_observation = asyncio.create_task(anext(observations))
                done, _ = await asyncio.wait(
                    (next_observation, writer), return_when=asyncio.FIRST_COMPLETED
                )
                if writer in done:
                    await writer
                    raise RuntimeError("diagnostic event writer stopped unexpectedly")
                try:
                    observation = next_observation.result()
                except StopAsyncIteration:
                    break
                next_observation = None
                self._accept(observation)
        finally:
            if next_observation is not None:
                if not next_observation.done():
                    next_observation.cancel()
                await asyncio.gather(next_observation, return_exceptions=True)
            try:
                await observations.aclose()
            finally:
                try:
                    if not writer.done():
                        finish = asyncio.create_task(self._queue.put(None))
                        try:
                            await asyncio.wait((finish, writer), return_when=asyncio.FIRST_COMPLETED)
                        finally:
                            if not finish.done():
                                finish.cancel()
                                await asyncio.gather(finish, return_exceptions=True)
                    await asyncio.shield(writer)
                finally:
                    if not writer.done():
                        writer.cancel()

    def _accept(self, observation: Observation) -> None:
        emitted = self.engine.observe(observation)
        durable = [event for event in emitted if not isinstance(event, TransientAnomaly)]
        if len(durable) > self._queue.maxsize - self._queue.qsize():
            raise RuntimeError("diagnostic event queue is full")
        self._ring.append(
            Sample(
                ts_epoch=utc_epoch(observation.timestamp_utc),
                gateway_ms=observation.gateway_rtt_ms,
                ext_primary_ms=observation.primary.rtt_ms,
                ext_secondary_ms=observation.secondary.rtt_ms,
                dns_ms=observation.dns.system_rtt_ms if observation.dns else None,
                dns_attempted=observation.dns is not None,
            )
        )
        self.transient_count += sum(isinstance(event, TransientAnomaly) for event in emitted)
        for event in durable:
            self._queue.put_nowait(event)

    async def _write_events(self) -> None:
        while (event := await self._queue.get()) is not None:
            await asyncio.to_thread(self._persist, event)

    def _persist(self, event: FaultOpened | FaultResolved) -> None:
        if isinstance(event, FaultOpened):
            if event.fault_code in self._open_ids:
                raise RuntimeError(f"duplicate open event for {event.fault_code.value}")
            self._open_ids[event.fault_code] = self._events.open_event(
                fault_code=event.fault_code,
                confidence=event.confidence.value,
                start_time=event.start_time,
                evidence_json=json.dumps(event.evidence, separators=(",", ":"), allow_nan=False),
                summary=event.summary,
            )
        else:
            event_id = self._open_ids[event.fault_code]
            self._events.close_event(
                event_id,
                end_time=event.end_time,
                duration_ms=event.duration_ms,
                duration_sec=event.duration_sec,
            )
            del self._open_ids[event.fault_code]

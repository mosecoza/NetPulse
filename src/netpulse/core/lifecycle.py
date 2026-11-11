"""Application lifecycle: drain flag, tracked tasks, WebSocket and child-process cleanup (SPEC 5.4)."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Coroutine
from typing import Any, Protocol

from netpulse.core.clock import ClockGuard, format_rfc3339

logger = logging.getLogger(__name__)


class WebSocketLike(Protocol):
    async def send_text(self, data: str) -> None: ...

    async def close(self, code: int = 1000) -> None: ...


class ChildProcessLike(Protocol):
    returncode: int | None

    def terminate(self) -> None: ...

    def kill(self) -> None: ...

    async def wait(self) -> int: ...


class DrainingError(RuntimeError):
    """The daemon is shutting down and no longer accepts new background work."""


WS_CLOSE_GOING_AWAY = 1001


class Lifecycle:
    def __init__(self, guard: ClockGuard) -> None:
        self._guard = guard
        self._draining = False
        self._tasks: set[asyncio.Task[Any]] = set()
        self._websockets: set[WebSocketLike] = set()
        self._children: set[ChildProcessLike] = set()

    @property
    def draining(self) -> bool:
        return self._draining

    def begin_draining(self) -> None:
        self._draining = True

    @property
    def task_count(self) -> int:
        return len(self._tasks)

    def spawn(self, coro: Coroutine[Any, Any, Any], *, name: str) -> asyncio.Task[Any]:
        """Run a tracked background task. Refused once draining has begun."""
        if self._draining:
            coro.close()
            raise DrainingError("shutting down")
        task = asyncio.create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Task[Any]) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.error(
                "background task failed",
                extra={"event": "task_failed", "task": task.get_name()},
                exc_info=task.exception(),
            )

    def register_websocket(self, websocket: WebSocketLike) -> None:
        self._websockets.add(websocket)

    def unregister_websocket(self, websocket: WebSocketLike) -> None:
        self._websockets.discard(websocket)

    def register_child(self, child: ChildProcessLike) -> None:
        self._children.add(child)

    def unregister_child(self, child: ChildProcessLike) -> None:
        self._children.discard(child)

    async def broadcast_shutdown_and_close(self, timeout: float) -> int:
        """Best-effort SERVER_SHUTDOWN frame then close; a slow client cannot exceed `timeout`.

        Returns the number of clients that did not finish within the timeout.
        """
        sockets = list(self._websockets)
        self._websockets.clear()
        if not sockets:
            return 0
        frame = json.dumps(
            {"type": "SERVER_SHUTDOWN", "ts_utc": format_rfc3339(self._guard.utc_now())}
        )

        async def notify(ws: WebSocketLike) -> None:
            await ws.send_text(frame)
            await ws.close(WS_CLOSE_GOING_AWAY)

        tasks = [asyncio.ensure_future(notify(ws)) for ws in sockets]
        _, pending = await asyncio.wait(tasks, timeout=max(0.0, timeout))
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.wait(pending, timeout=0.5)
        failed = len(pending) + sum(
            1 for t in tasks if t.done() and not t.cancelled() and t.exception() is not None
        )
        if failed:
            logger.warning(
                "some WebSocket clients did not receive SERVER_SHUTDOWN",
                extra={"event": "ws_shutdown_incomplete", "clients": failed},
            )
        return failed

    async def cancel_tasks(self, timeout: float) -> list[str]:
        """Cancel tracked tasks and wait up to `timeout`; returns names still running."""
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        if not tasks:
            return []
        _, pending = await asyncio.wait(tasks, timeout=max(0.0, timeout))
        return [t.get_name() for t in pending]

    async def terminate_children(self, grace: float) -> int:
        """Terminate owned children, kill stragglers after `grace`, and reap them.

        Returns how many children could not be reaped.
        """
        children = list(self._children)
        self._children.clear()
        for child in children:
            if child.returncode is None:
                _safe(child.terminate)
        survivors = await self._wait_all(children, grace)
        for child in survivors:
            _safe(child.kill)
        return len(await self._wait_all(survivors, 2.0))

    @staticmethod
    async def _wait_all(children: list[ChildProcessLike], timeout: float) -> list[ChildProcessLike]:
        if not children:
            return []
        waiters = [asyncio.ensure_future(c.wait()) for c in children]
        _, pending = await asyncio.wait(waiters, timeout=max(0.0, timeout))
        for waiter in pending:
            waiter.cancel()
        return [c for c, w in zip(children, waiters) if w in pending]


def _safe(action) -> None:
    try:
        action()
    except ProcessLookupError:
        pass
    except OSError:
        logger.warning("child process signal failed", exc_info=True)

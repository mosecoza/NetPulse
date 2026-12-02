"""Daemon entry point: loopback-only Uvicorn server with a per-boot session token."""

from __future__ import annotations

import logging
import os
import socket
import sys
import threading
from types import FrameType

import uvicorn
from fastapi import FastAPI

from netpulse.api.app import create_app
from netpulse.core.config import Settings
from netpulse.core.logging_setup import configure_logging
from netpulse.core.security import generate_token, write_token_file
from netpulse.runtime import SHUTDOWN_DEADLINE_SECONDS, Runtime

logger = logging.getLogger(__name__)

class NetPulseServer(uvicorn.Server):
    """Uvicorn server that drains the application before closing client connections.

    Uvicorn would otherwise close WebSockets itself before the lifespan shutdown runs,
    so clients would never see SERVER_SHUTDOWN. Signal handling stays with Uvicorn.
    In-flight requests share the same total deadline as the runtime cleanup.
    """

    def __init__(self, config: uvicorn.Config, runtime: Runtime) -> None:
        super().__init__(config)
        self.runtime = runtime
        self._connections_wait_started = False
        self._connections_wait_finished = False
        self._shutdown_watchdog: threading.Timer | None = None
        runtime.on_exit_requested = self._request_exit

    def _request_exit(self) -> None:
        self.should_exit = True

    async def _wait_tasks_to_complete(self) -> None:
        self._connections_wait_started = True
        await super()._wait_tasks_to_complete()
        self._connections_wait_finished = True

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        self._arm_forced_exit()
        report = await self.runtime.shutdown()
        self.config.timeout_graceful_shutdown = max(
            0.5, SHUTDOWN_DEADLINE_SECONDS - report.duration_seconds
        )
        await super().shutdown(sockets)
        if self._connections_wait_started and not self._connections_wait_finished:
            self.runtime.mark_unclean("in-flight requests were cancelled at the shutdown deadline")
    def _arm_forced_exit(self) -> None:
        def force_exit() -> None:
            logger.critical("shutdown deadline expired", extra={"event": "forced_exit"})
            os._exit(1)

        self._shutdown_watchdog = threading.Timer(SHUTDOWN_DEADLINE_SECONDS, force_exit)
        self._shutdown_watchdog.daemon = True
        self._shutdown_watchdog.start()

    def cancel_watchdog(self) -> None:
        if self._shutdown_watchdog is not None:
            self._shutdown_watchdog.cancel()

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        super().handle_exit(sig, frame)
        # Uvicorn re-raises captured signals after a graceful stop, which would replace
        # our exit status with a signal death. NetPulse reports its own status instead.
        captured = getattr(self, "_captured_signals", None)
        if captured is not None:
            captured.clear()


def run_server(app: FastAPI, runtime: Runtime, settings: Settings) -> int:
    """Serve until stopped. Returns 0 after a clean shutdown, 1 if cleanup was incomplete."""
    config = uvicorn.Config(
        app,
        host=settings.host,
        port=settings.port,
        access_log=False,  # Uvicorn's WebSocket lines are masked by RedactingFilter instead
        log_config=None,
        lifespan="on",
    )
    server = NetPulseServer(config, runtime)
    try:
        server.run()
    finally:
        server.cancel_watchdog()
    report = runtime.shutdown_report
    return 0 if report is not None and report.clean else 1


def main() -> int:
    configure_logging()
    settings = Settings.from_env()
    token = generate_token()
    write_token_file(settings.token_path, token)
    runtime = Runtime(settings, live_collection=True)
    app = create_app(settings, token, runtime=runtime)
    logger.info(
        "starting", extra={"event": "startup", "host": settings.host, "port": settings.port}
    )
    return run_server(app, runtime, settings)


if __name__ == "__main__":
    sys.exit(main())

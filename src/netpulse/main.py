"""Daemon entry point: loopback-only Uvicorn server with a per-boot session token."""

from __future__ import annotations

import logging
import socket
import sys
from types import FrameType

import uvicorn
from fastapi import FastAPI

from netpulse.api.app import create_app
from netpulse.core.config import Settings
from netpulse.core.logging_setup import configure_logging
from netpulse.core.security import generate_token, write_token_file
from netpulse.runtime import Runtime

logger = logging.getLogger(__name__)


class NetPulseServer(uvicorn.Server):
    """Uvicorn server that drains the application before closing client connections.

    Uvicorn would otherwise close WebSockets itself before the lifespan shutdown runs,
    so clients would never see SERVER_SHUTDOWN. Signal handling stays with Uvicorn.
    """

    def __init__(self, config: uvicorn.Config, runtime: Runtime) -> None:
        super().__init__(config)
        self.runtime = runtime
        runtime.on_exit_requested = self._request_exit

    def _request_exit(self) -> None:
        self.should_exit = True

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        await self.runtime.shutdown()
        await super().shutdown(sockets)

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
        access_log=False,  # access logs would include the WebSocket ?token= query string
        log_config=None,
        lifespan="on",
    )
    NetPulseServer(config, runtime).run()
    report = runtime.shutdown_report
    return 0 if report is not None and report.clean else 1


def main() -> int:
    configure_logging()
    settings = Settings.from_env()
    token = generate_token()
    write_token_file(settings.token_path, token)
    runtime = Runtime(settings)
    app = create_app(settings, token, runtime=runtime)
    logger.info(
        "starting", extra={"event": "startup", "host": settings.host, "port": settings.port}
    )
    return run_server(app, runtime, settings)


if __name__ == "__main__":
    sys.exit(main())

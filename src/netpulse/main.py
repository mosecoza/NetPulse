"""Daemon entry point: loopback-only Uvicorn server with a per-boot session token."""

from __future__ import annotations

import logging

import uvicorn

from netpulse.api.app import create_app
from netpulse.core.config import Settings
from netpulse.core.logging_setup import configure_logging
from netpulse.core.security import generate_token, write_token_file

logger = logging.getLogger(__name__)


def main() -> None:
    configure_logging()
    settings = Settings.from_env()
    token = generate_token()
    write_token_file(settings.token_path, token)
    app = create_app(settings, token)
    logger.info("starting", extra={"event": "startup", "host": settings.host, "port": settings.port})
    # Uvicorn access logging is off: it would record the WebSocket ?token= query string.
    uvicorn.run(
        app,
        host=settings.host,
        port=settings.port,
        access_log=False,
        log_config=None,
    )


if __name__ == "__main__":
    main()

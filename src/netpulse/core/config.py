"""Runtime settings. The daemon binds to loopback only (SPEC section 9.1)."""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from pathlib import Path

LOOPBACK_HOST = "127.0.0.1"
DEFAULT_PORT = 8080


def default_data_dir() -> Path:
    if sys.platform == "win32":
        base = os.environ.get("LOCALAPPDATA")
        if base:
            return Path(base) / "NetPulse"
        return Path.home() / "AppData" / "Local" / "NetPulse"
    return Path.home() / ".config" / "netpulse"


@dataclass(frozen=True)
class Settings:
    port: int = DEFAULT_PORT
    data_dir: Path = field(default_factory=default_data_dir)

    def __post_init__(self) -> None:
        if not 1 <= self.port <= 65535:
            raise ValueError("port must be between 1 and 65535")

    @property
    def host(self) -> str:
        return LOOPBACK_HOST

    @property
    def db_path(self) -> Path:
        return self.data_dir / "netpulse.db"

    @property
    def token_path(self) -> Path:
        return self.data_dir / "session.token"

    @property
    def allowed_hosts(self) -> frozenset[str]:
        return frozenset({f"{LOOPBACK_HOST}:{self.port}", f"localhost:{self.port}"})

    @property
    def allowed_origin(self) -> str:
        return f"http://{LOOPBACK_HOST}:{self.port}"

    @classmethod
    def from_env(cls) -> "Settings":
        kwargs: dict[str, object] = {}
        if port := os.environ.get("NETPULSE_PORT"):
            kwargs["port"] = int(port)
        if data_dir := os.environ.get("NETPULSE_DATA_DIR"):
            kwargs["data_dir"] = Path(data_dir)
        return cls(**kwargs)

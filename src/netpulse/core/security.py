"""Per-boot session token creation and verification (SPEC section 9.1)."""

from __future__ import annotations

import csv
import hmac
import io
import os
import secrets
import subprocess
import sys
from pathlib import Path


def generate_token() -> str:
    return secrets.token_urlsafe(32)


def verify_token(presented: str | None, expected: str) -> bool:
    if not presented:
        return False
    return hmac.compare_digest(presented.encode("utf-8"), expected.encode("utf-8"))


def write_token_file(path: Path, token: str) -> None:
    """Write the token readable only by the current user; fail closed otherwise.

    Any existing file is removed first so no stale ACL entry or permission can survive.
    """
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.unlink(missing_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        if sys.platform == "win32":
            os.close(fd)
            fd = -1
            _restrict_to_current_user_windows(path)
            path.write_text(token, encoding="ascii")
        else:
            os.fchmod(fd, 0o600)
            os.write(fd, token.encode("ascii"))
    finally:
        if fd != -1:
            os.close(fd)


def _current_user_sid() -> str:
    result = subprocess.run(
        ["whoami", "/user", "/fo", "csv", "/nh"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    row = next(csv.reader(io.StringIO(result.stdout.strip())))
    sid = row[1]
    if not sid.startswith("S-1-"):
        raise RuntimeError("could not determine the current user SID")
    return sid


def _restrict_to_current_user_windows(path: Path) -> None:
    sid = _current_user_sid()
    subprocess.run(
        ["icacls", str(path), "/inheritance:r", "/grant:r", f"*{sid}:(F)"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )

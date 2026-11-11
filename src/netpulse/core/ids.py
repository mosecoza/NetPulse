"""ULID-based identifiers for traces and job runs (SPEC section 11.1)."""

from __future__ import annotations

import os
import re
import time

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_ULID_PATTERN = "[0-9A-HJKMNP-TV-Z]{26}"

TRACE_ID_RE = re.compile(rf"^tr_{_ULID_PATTERN}$")
RUN_ID_RE = re.compile(rf"^run_(?:st|isp)_{_ULID_PATTERN}$")

RUN_KINDS = frozenset({"st", "isp"})


def new_ulid(timestamp_ms: int | None = None) -> str:
    """Return a 26-character Crockford base32 ULID.

    The timestamp is an identifier component only; it is never used as a duration.
    """
    if timestamp_ms is None:
        timestamp_ms = time.time_ns() // 1_000_000
    if not 0 <= timestamp_ms < 1 << 48:
        raise ValueError("ULID timestamp must fit in 48 bits")
    value = (timestamp_ms << 80) | int.from_bytes(os.urandom(10), "big")
    chars = []
    for _ in range(26):
        chars.append(_CROCKFORD[value & 0x1F])
        value >>= 5
    return "".join(reversed(chars))


def new_trace_id() -> str:
    return f"tr_{new_ulid()}"


def new_run_id(kind: str) -> str:
    if kind not in RUN_KINDS:
        raise ValueError(f"unknown run kind: {kind!r}")
    return f"run_{kind}_{new_ulid()}"


def is_valid_trace_id(value: object) -> bool:
    return isinstance(value, str) and TRACE_ID_RE.fullmatch(value) is not None

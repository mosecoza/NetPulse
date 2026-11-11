"""Generic trigger endpoint for keyed jobs (SPEC section 7.3)."""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header
from fastapi.responses import JSONResponse

from netpulse.core.errors import ApiError, ErrorCode
from netpulse.core.jobs import JobService


def parse_idempotency_key(raw: str | None) -> str | None:
    """Accept only a canonical lowercase UUIDv4, or no key at all."""
    if raw is None:
        return None
    try:
        parsed = uuid.UUID(raw)
    except ValueError:
        parsed = None
    if parsed is None or parsed.version != 4 or str(parsed) != raw.lower():
        raise ApiError(
            422,
            ErrorCode.INVALID_PAYLOAD_RANGE,
            "Idempotency-Key must be a UUIDv4.",
            {"header": "Idempotency-Key"},
        )
    return str(parsed)


def build_trigger_router(
    *,
    service: JobService,
    dependencies: Sequence[Any] = (),
    initial_extra: Mapping[str, Any] | None = None,
) -> APIRouter:
    """POST route for one job endpoint.

    `dependencies` run first and enforce current authorization and consent, which also
    apply to replays. Consent-gated endpoints supply their check here.
    """
    router = APIRouter()

    @router.post(service.endpoint, status_code=202, dependencies=[Depends(d) for d in dependencies])
    async def trigger(
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    ) -> JSONResponse:
        key = parse_idempotency_key(idempotency_key)
        result = await service.submit(key, initial_extra)
        return JSONResponse(result.body, status_code=result.status_code)

    return router

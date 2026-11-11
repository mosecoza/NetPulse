"""Standard error envelope and API exceptions (SPEC sections 7.1 and 7.2)."""

from __future__ import annotations

import logging
from enum import StrEnum
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from netpulse.core.trace import current_trace_id

logger = logging.getLogger(__name__)


class ErrorCode(StrEnum):
    UNAUTHORIZED = "UNAUTHORIZED"
    FORBIDDEN_ORIGIN = "FORBIDDEN_ORIGIN"
    CONSENT_REQUIRED = "CONSENT_REQUIRED"
    INVALID_TARGET_DOMAIN = "INVALID_TARGET_DOMAIN"
    INVALID_PAYLOAD_PRECISION = "INVALID_PAYLOAD_PRECISION"
    INVALID_PAYLOAD_RANGE = "INVALID_PAYLOAD_RANGE"
    JOB_ALREADY_RUNNING = "JOB_ALREADY_RUNNING"
    PROBE_COOLDOWN_ACTIVE = "PROBE_COOLDOWN_ACTIVE"
    NOT_FOUND = "NOT_FOUND"
    METHOD_NOT_ALLOWED = "METHOD_NOT_ALLOWED"
    SERVER_SHUTTING_DOWN = "SERVER_SHUTTING_DOWN"
    INTERNAL_ERROR = "INTERNAL_ERROR"


class ApiError(Exception):
    def __init__(
        self,
        status_code: int,
        code: ErrorCode,
        message: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details or {}


def error_envelope(
    code: ErrorCode,
    message: str,
    details: dict[str, Any] | None = None,
    trace_id: str | None = None,
) -> dict[str, Any]:
    return {
        "error": {
            "code": code.value,
            "message": message,
            "details": details or {},
            "trace_id": trace_id if trace_id is not None else current_trace_id(),
        }
    }


def error_response(
    status_code: int,
    code: ErrorCode,
    message: str,
    details: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    return JSONResponse(
        error_envelope(code, message, details), status_code=status_code, headers=headers
    )


_STATUS_CODES = {
    401: ErrorCode.UNAUTHORIZED,
    403: ErrorCode.FORBIDDEN_ORIGIN,
    404: ErrorCode.NOT_FOUND,
    405: ErrorCode.METHOD_NOT_ALLOWED,
    409: ErrorCode.JOB_ALREADY_RUNNING,
    429: ErrorCode.PROBE_COOLDOWN_ACTIVE,
    503: ErrorCode.SERVER_SHUTTING_DOWN,
}


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def _api_error(_: Request, exc: ApiError) -> JSONResponse:
        return error_response(exc.status_code, exc.code, exc.message, exc.details)

    @app.exception_handler(StarletteHTTPException)
    async def _http_error(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = _STATUS_CODES.get(exc.status_code, ErrorCode.INTERNAL_ERROR)
        return error_response(
            exc.status_code, code, str(exc.detail), headers=getattr(exc, "headers", None)
        )

    @app.exception_handler(RequestValidationError)
    async def _validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        # Report location and rule only; never echo submitted values.
        problems = [
            {"loc": [str(part) for part in err["loc"]], "type": err["type"]}
            for err in exc.errors()
        ]
        return error_response(
            422,
            ErrorCode.INVALID_PAYLOAD_RANGE,
            "Request payload failed validation.",
            {"errors": problems},
        )

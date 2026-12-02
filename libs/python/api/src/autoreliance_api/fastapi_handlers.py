"""FastAPI integration (`fastapi` extra): exception handlers that turn ApiError, principal and tenant errors, timeouts,
and unexpected exceptions into application/problem+json responses. trace_id() supplies the request's trace ID (for
example autoreliance_observability.current_ids()[0])."""
from __future__ import annotations

from typing import Callable

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .problems import CONTENT_TYPE, from_exception


def problem_response(error: BaseException, trace_id: str | None) -> JSONResponse:
    status, body = from_exception(error, trace_id)
    return JSONResponse(body, status_code=status, media_type=CONTENT_TYPE)


def install(app: FastAPI, trace_id: Callable[[], str | None]) -> None:
    async def handle(_request: Request, exc: Exception):
        return problem_response(exc, trace_id())

    app.add_exception_handler(Exception, handle)

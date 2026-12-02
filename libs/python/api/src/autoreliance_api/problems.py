"""RFC 9457 application/problem+json bodies (Req 12.10; the Java Problems): type, title, status, detail, correlationId
(a new UUID per response, logged with the trace ID), traceId, and optional code and errors. instance is never set, so a
cross-tenant 404 and a missing-entity 404 have the same body apart from correlationId and traceId. Bodies never carry a
credential, a stack trace, or the message of an unexpected exception."""
from __future__ import annotations

import enum
import logging
import re
import socket
import uuid
from dataclasses import dataclass, field

LOG = logging.getLogger(__name__)
BASE = "https://errors.autoreliance.example/"
CONTENT_TYPE = "application/problem+json"
NOT_FOUND_DETAIL = "The requested resource does not exist."
_TRACE = re.compile(r"^[0-9a-f]{32}$")


class ProblemType(enum.Enum):
    BAD_REQUEST = (400, "bad-request", "Bad Request")
    UNAUTHORIZED = (401, "unauthorized", "Unauthorized")
    FORBIDDEN = (403, "forbidden", "Forbidden")
    NOT_FOUND = (404, "not-found", "Not Found")
    PAYLOAD_TOO_LARGE = (413, "payload-too-large", "Payload Too Large")
    INTERNAL_ERROR = (500, "internal-error", "Internal Server Error")
    GATEWAY_TIMEOUT = (504, "gateway-timeout", "Gateway Timeout")

    @property
    def status(self) -> int:
        return self.value[0]

    @property
    def uri(self) -> str:
        return BASE + self.value[1]

    @property
    def title(self) -> str:
        return self.value[2]


@dataclass(frozen=True)
class FieldError:
    pointer: str
    message: str


@dataclass
class ApiError(Exception):
    """A request the component rejects with a problem+json response. detail is shown to the caller: never a secret."""
    type: ProblemType
    detail: str
    code: str | None = None
    errors: list[FieldError] = field(default_factory=list)

    def __post_init__(self):
        super().__init__(f"{self.type.name}: {self.detail}")

    @classmethod
    def bad_request(cls, detail: str, *errors: FieldError) -> "ApiError":
        return cls(ProblemType.BAD_REQUEST, detail, None, list(errors))

    @classmethod
    def not_found(cls) -> "ApiError":
        """The single body for a missing entity and for an entity of another tenant (Req 12.10, 15.4)."""
        return cls(ProblemType.NOT_FOUND, NOT_FOUND_DETAIL)


def problem(type_: ProblemType, detail: str | None, trace_id: str | None, code: str | None = None,
            errors: list[FieldError] | None = None) -> tuple[int, dict]:
    body = {"type": type_.uri, "title": type_.title, "status": type_.status}
    if detail:
        body["detail"] = detail
    correlation_id = str(uuid.uuid4())
    body["correlationId"] = correlation_id
    if isinstance(trace_id, str) and _TRACE.match(trace_id):
        body["traceId"] = trace_id
    if code:
        body["code"] = code
    if errors:
        body["errors"] = [{"pointer": e.pointer, "message": e.message} for e in errors]
    LOG.log(logging.ERROR if type_.status >= 500 else logging.INFO, "problem %s %s correlationId=%s traceId=%s",
            type_.status, type_.uri, correlation_id, trace_id)
    return type_.status, body


def not_found(trace_id: str | None) -> tuple[int, dict]:
    return problem(ProblemType.NOT_FOUND, NOT_FOUND_DETAIL, trace_id)


def _class_names(e: BaseException) -> set[str]:
    return {c.__name__ for c in type(e).__mro__}


def from_exception(error: BaseException, trace_id: str | None) -> tuple[int, dict]:
    """ApiError to its type; principal failures to 401; tenant mismatches to 403; timeouts to 504; else 500."""
    if isinstance(error, ApiError):
        return problem(error.type, error.detail, trace_id, error.code, error.errors)
    names = _class_names(error)
    if names & {"PrincipalVerificationError", "MissingTenantError"}:
        return problem(ProblemType.UNAUTHORIZED, "A verified principal is required.", trace_id)
    if "TenantMismatchError" in names:
        return problem(ProblemType.FORBIDDEN, "The request names a tenant other than the caller's.", trace_id)
    e: BaseException | None = error
    while e is not None:
        if isinstance(e, (TimeoutError, socket.timeout)) or "TimeoutException" in _class_names(e):
            return problem(ProblemType.GATEWAY_TIMEOUT, "A downstream dependency did not answer in time.", trace_id)
        e = e.__cause__ or e.__context__
    LOG.error("unexpected error, traceId=%s", trace_id, exc_info=error)
    return problem(ProblemType.INTERNAL_ERROR, "An unexpected error occurred.", trace_id)

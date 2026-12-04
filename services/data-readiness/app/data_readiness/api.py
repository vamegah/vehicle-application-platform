"""REST routes of the Ingestion_Pipeline (task 6.7), exactly as contracts/openapi/data-readiness.yaml defines them:
POST /api/v1/data-readiness/ingest/{sourceType} (202), GET /api/v1/data-readiness/ingestions/{ingestionId}, and the data
quality reports GET /api/v1/data-readiness/quality-reports (cursor-paginated) and .../quality-reports/{sourceSystem}. The
tenant is the one of the verified Internal_Principal (the middleware has already rejected a bare X-Tenant-Id); the
body is never trusted to name a tenant. Responses use the shared { data, meta } envelope and problem+json."""
from __future__ import annotations
import logging
import uuid
from datetime import datetime, timezone
from typing import Callable
from autoreliance_api import ApiError, FieldError, ProblemType, envelope, page, parse_page
from autoreliance_tenancy import context
from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from . import pipeline
from .ingest_schema import MAX_BODY_BYTES, SOURCE_SYSTEM, SOURCE_TYPES, parse_batch
from .runtime import Runtime
LOG = logging.getLogger(__name__)
INGEST_PATH = "/api/v1/data-readiness/ingest/{source_type}"
INGESTION_PATH = "/api/v1/data-readiness/ingestions/{ingestion_id}"
QUALITY_PATH = "/api/v1/data-readiness/quality-reports"
QUALITY_ONE_PATH = QUALITY_PATH + "/{source_system}"
INGEST_ROLES = frozenset({"data-engineer"})
READ_ROLES = frozenset({"data-engineer", "auditor"})
def principal_with(roles: frozenset):
    principal = context.tenant()
    if principal is None:
        raise ApiError(ProblemType.UNAUTHORIZED, "A verified tenant principal is required.")
    if not principal.roles & roles:
        raise ApiError(ProblemType.FORBIDDEN, "The principal's role does not allow this operation.")
    return principal
def too_large() -> ApiError:
    return ApiError(ProblemType.PAYLOAD_TOO_LARGE, f"The request body is larger than {MAX_BODY_BYTES} bytes.")
def register(app: FastAPI, runtime: Callable[[], Runtime]) -> None:
    @app.post(INGEST_PATH, status_code=202, operation_id="dataReadinessIngest")
    async def ingest(source_type: str, request: Request):
        principal = principal_with(INGEST_ROLES)
        if source_type not in SOURCE_TYPES:
            raise ApiError.bad_request("Unknown source type.", FieldError("/sourceType", f"must be one of {', '.join(SOURCE_TYPES)}"))
        if source_type == "can-log":
            raise ApiError.bad_request("A CAN log is submitted as multipart/form-data, which this service does not accept yet.",
                                       FieldError("/sourceType", "can-log is not available"))
        if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json":
            raise ApiError.bad_request("The request body must be application/json.", FieldError("/", "unsupported content type"))
        declared = request.headers.get("content-length", "")
        if declared.isdigit() and int(declared) > MAX_BODY_BYTES:
            raise too_large()
        body = await request.body()
        if len(body) > MAX_BODY_BYTES:
            raise too_large()
        batch = parse_batch(body)
        resources, tenant = runtime(), str(principal.tenant_id)
        view, pending = await run_in_threadpool(
            lambda: resources.tenant_db.in_tenant_transaction(
                principal.tenant_id, lambda conn: pipeline.submit(conn, resources.keys, tenant, source_type, batch)))
        if pending:
            try:
                await run_in_threadpool(resources.enqueue, tenant, view["ingestionId"])
            except Exception as error:  # noqa: BLE001 - the ingestion is stored; it stays `accepted` until a worker picks it up
                LOG.error("cannot enqueue ingestion %s: %s", view["ingestionId"], type(error).__name__)
        return JSONResponse(envelope(view, principal, principal.trace_id), status_code=202)
    @app.get(INGESTION_PATH, operation_id="dataReadinessGetIngestion")
    async def get_ingestion(ingestion_id: str):
        principal = principal_with(READ_ROLES)
        try:
            ingestion = str(uuid.UUID(ingestion_id))
        except ValueError:
            raise ApiError.bad_request("The ingestion ID is not a UUID.", FieldError("/ingestionId", "must be a UUID")) from None
        resources = runtime()
        view = await run_in_threadpool(
            lambda: resources.tenant_db.in_tenant_transaction(principal.tenant_id, lambda conn: pipeline.get_ingestion(conn, ingestion)))
        if view is None:
            raise ApiError.not_found()
        return envelope(view, principal, principal.trace_id)
    @app.get(QUALITY_PATH, operation_id="dataReadinessListQualityReports")
    async def list_quality_reports(request: Request):
        principal = principal_with(READ_ROLES)
        resources = runtime()
        cursors = await run_in_threadpool(resources.cursors)
        wanted = parse_page(request.query_params, principal, cursors)
        reports, next_position = await run_in_threadpool(
            lambda: resources.tenant_db.in_tenant_transaction(
                principal.tenant_id, lambda conn: pipeline.quality_reports(conn, wanted.position, wanted.limit, datetime.now(timezone.utc))))
        return page(reports, principal, principal.trace_id, cursors.issue(principal, next_position) if next_position else None)
    @app.get(QUALITY_ONE_PATH, operation_id="dataReadinessGetQualityReport")
    async def get_quality_report(source_system: str):
        principal = principal_with(READ_ROLES)
        if not SOURCE_SYSTEM.match(source_system):
            raise ApiError.bad_request("The source system name is not valid.", FieldError("/sourceSystem", "does not match the contract pattern"))
        resources = runtime()
        report = await run_in_threadpool(
            lambda: resources.tenant_db.in_tenant_transaction(
                principal.tenant_id, lambda conn: pipeline.quality_report(conn, source_system, datetime.now(timezone.utc))))
        if report is None:
            raise ApiError.not_found()
        return envelope(report, principal, principal.trace_id)

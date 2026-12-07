"""GET /admin/v1/layout-cache/{tenantId} of data-readiness (task 6.15; contracts/openapi/admin.yaml, design "Layout read-back").
Served only by the data-readiness-consumer process, the one data-readiness process that holds the storage layout cache, on its internal
management port admin-cache (8081/TCP), by an app of its own that serves nothing else. Internal only: the gateway has no route to it.
It returns the layout this process loaded at adapter initialization, with the Vault KV v2 version and the load time; it reads neither
Vault nor the object store, and returns no credential, key ARN, document, text, or ingest field.
- The principal must be a platform operator, audience data-readiness, whose targetTenantId is the path tenant (PrincipalMiddleware).
- Every call, allowed or denied, writes an audit.event.recorded event (operator form, action layout-cache.read) through the
  data-readiness outbox before the answer, with the target tenant as the envelope tenant. A call that cannot be audited is answered 503.
  A call without a principal is recorded as operatorPrincipal "unauthenticated"; a malformed tenant has no tenant to record it under,
  so it is logged and answered 400.
- 404 for a tenant this process did not load; 503 for a tenant whose layout entry was refused at initialization, and on any failure of
  its own. A 503 never carries a cached value. Only GET is allowed."""
from __future__ import annotations
import logging
import re
import uuid
from datetime import datetime, timezone
from typing import Callable
from autoreliance_events import outbox
from autoreliance_tenancy import PrincipalMiddleware, Rejection, context
from autoreliance_tenancy.db import TenantDb
from autoreliance_tenancy.middleware import trace_id_of
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from .storage import LayoutRefused, LayoutResolver
LOG = logging.getLogger(__name__)
SCHEMA = "data_readiness"
AUDIENCE = "data-readiness"
ROUTE = "/admin/v1/layout-cache/{tenantId}"
ACTION = "layout-cache.read"
PORT = 8081
PROBLEM_BASE = "https://errors.autoreliance.example/"
_TENANT = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_PATH = re.compile(r"^/admin/v1/layout-cache/([^/]+)$")
def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
def _stamp(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
class AuditWriter:
    """Writes the operator audit event through the outbox of the target tenant, in its own transaction."""
    def __init__(self, tenant_db: TenantDb):
        self._db = tenant_db
    def __call__(self, target: str, operator: str, result: str, trace_id: str) -> None:
        now = _now()
        event = {"eventId": str(uuid.uuid4()), "eventType": "audit.event.recorded", "version": 1, "tenantId": target, "occurredAt": now,
                 "payload": {"sourceContext": "data-readiness", "operatorPrincipal": operator, "targetTenantId": target, "action": ACTION,
                             "result": result, "route": ROUTE, "occurredAt": now, "traceId": trace_id}}
        self._db.in_tenant_transaction(target, lambda conn: outbox.write(conn, SCHEMA, event))
def _problem(status: int, kind: str, title: str, detail: str, path: str, trace_id: str) -> JSONResponse:
    return JSONResponse({"type": PROBLEM_BASE + kind, "title": title, "status": status, "detail": detail, "instance": path,
                         "traceId": trace_id, "correlationId": str(uuid.uuid4())}, status_code=status, media_type="application/problem+json")
def create_admin_app(layouts: LayoutResolver, process_id: str, audit: Callable[[str, str, str, str], None], verifier) -> FastAPI:
    app = FastAPI(title="data-readiness admin-cache", openapi_url=None, docs_url=None, redoc_url=None)
    @app.get("/admin/v1/layout-cache/{tenant_id}", operation_id="getLayoutCache")
    def layout_cache(tenant_id: str, request: Request):
        trace_id = trace_id_of([(k.lower(), v) for k, v in request.headers.items()])
        path = request.url.path
        operator = context.operator()
        try:
            layout = layouts.layout(tenant_id)
        except LayoutRefused:
            refused = layouts.refused(tenant_id) is not None
            result = "error" if refused else "denied"
            try:
                audit(tenant_id, operator.subject, result, trace_id)
            except Exception:  # noqa: BLE001
                LOG.exception("the layout-cache audit write failed")
                return _problem(503, "service-unavailable", "Service Unavailable", "the audit record could not be written", path, trace_id)
            if refused:
                return _problem(503, "service-unavailable", "Service Unavailable",
                                f"the layout of this tenant was refused when {process_id} initialized", path, trace_id)
            return _problem(404, "not-found", "Not Found", "no such tenant", path, trace_id)
        try:
            audit(tenant_id, operator.subject, "allowed", trace_id)
        except Exception:  # noqa: BLE001
            LOG.exception("the layout-cache audit write failed")
            return _problem(503, "service-unavailable", "Service Unavailable", "the audit record could not be written", path, trace_id)
        data = {"process": process_id, "value": layout.layout, "reason": layout.reason, "approvalRef": layout.approval_ref,
                "approvedAt": layout.approved_at, "vaultVersion": layout.version, "loadedAt": _stamp(layout.loaded_at)}
        return {"data": data, "meta": {"traceId": trace_id, "tenantId": None, "targetTenantId": tenant_id}}
    def on_rejection(rejection: Rejection) -> None:
        m = _PATH.match(rejection.route)
        target = m.group(1) if m else None
        if target is None or not _TENANT.match(target):
            LOG.warning("admin-cache call rejected with no valid target tenant: %s", rejection.kind)
            return
        audit(target, rejection.subject or "unauthenticated", "denied", uuid.uuid4().hex)
    # The principal check (every rejection audited) runs inside the route and method checks below, which are added after it and so
    # run first: a malformed tenant is 400 and a method other than GET is 405 whoever calls.
    app.add_middleware(PrincipalMiddleware, verifier=verifier, audience=AUDIENCE, listener=on_rejection)
    @app.middleware("http")
    async def malformed_and_methods(request: Request, call_next):
        trace_id = trace_id_of([(k.lower(), v) for k, v in request.headers.items()])
        m = _PATH.match(request.url.path)
        if m is None:
            return _problem(404, "not-found", "Not Found", "no such route", request.url.path, trace_id)
        if request.method != "GET":
            return JSONResponse({"type": PROBLEM_BASE + "method-not-allowed", "title": "Method Not Allowed", "status": 405,
                                 "detail": "only GET is allowed", "instance": request.url.path, "traceId": trace_id,
                                 "correlationId": str(uuid.uuid4())}, status_code=405, media_type="application/problem+json",
                                headers={"allow": "GET"})
        if not _TENANT.match(m.group(1)):
            LOG.warning("admin-cache call with a malformed tenant id")
            return _problem(400, "bad-request", "Bad Request", "the target tenant is not a lowercase UUID", request.url.path, trace_id)
        return await call_next(request)
    return app

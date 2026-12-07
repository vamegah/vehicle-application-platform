"""Unit tests of the ASGI middleware with FastAPI (task 4.4b): bare header, header-versus-principal mismatch, operator
routes, and the in-process cross-context check."""
from __future__ import annotations

import uuid

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from autoreliance_tenancy import (MissingTenantError, PrincipalMiddleware, TenantMismatchError, context, receive_in_process,
                                  require_authorized, require_same_tenant)
from tokens import TENANT_A, TENANT_B, Tokens

AUD = "data-readiness"
HEALTH = "/api/v1/data-readiness/health"


@pytest.fixture
def setup():
    tokens, rejections, seen = Tokens(), [], {}
    app = FastAPI()

    @app.get(HEALTH)
    def health():
        return {"status": "UP"}

    @app.get("/api/v1/data-readiness/reports")
    def reports():
        seen["principal"] = context.current()
        return {"tenant": str(context.require_tenant_id())}

    @app.get("/admin/v1/layout-cache/{tenant_id}")
    def layout_cache(tenant_id: str):
        try:
            context.require_tenant_id()
            seen["tenant_read"] = "allowed"
        except MissingTenantError:
            seen["tenant_read"] = "refused"
        op = context.operator()
        return {"target": str(op.target_tenant_id), "tenantIsNone": context.tenant() is None}

    app.add_middleware(PrincipalMiddleware, verifier=tokens.verifier(), audience=AUD, open_paths={HEALTH}, listener=rejections.append)
    return TestClient(app), tokens, rejections, seen


def get(client, path, bearer=None, tenants=()):
    headers = [("authorization", f"Bearer {bearer}")] if bearer else []
    headers += [("x-tenant-id", t) for t in tenants]
    return client.get(path, headers=headers)


def problem(r, status):
    assert r.status_code == status
    assert r.headers["content-type"] == "application/problem+json"
    assert r.json()["status"] == status
    # The Problem schema of contracts/openapi/common/components.yaml requires a type URI and a correlationId (task 6.11).
    body = r.json()
    assert body["type"] == "https://errors.autoreliance.example/" + ("unauthorized" if status == 401 else "forbidden")
    assert body["title"] == ("Unauthorized" if status == 401 else "Forbidden") and body["correlationId"]
    assert str(uuid.UUID(body["correlationId"])) == body["correlationId"]
    return body


def test_the_health_probe_needs_no_principal(setup):
    client, *_ = setup
    assert get(client, HEALTH).status_code == 200


def test_a_valid_principal_is_bound_for_the_request(setup):
    client, tokens, rejections, seen = setup
    r = get(client, "/api/v1/data-readiness/reports", tokens.tenant_token(TENANT_A, AUD), [TENANT_A])
    assert r.status_code == 200 and r.json() == {"tenant": TENANT_A}
    assert seen["principal"].tenant_id == uuid.UUID(TENANT_A) and rejections == []
    assert context.current() is None


def test_a_bare_tenant_header_without_a_principal_is_rejected(setup):
    client, _, rejections, _ = setup
    body = problem(get(client, "/api/v1/data-readiness/reports", None, [TENANT_A]), 401)
    assert "bare X-Tenant-Id" in body["detail"]
    [x] = rejections
    assert (x.kind, x.claimed_tenant) == ("UNAUTHENTICATED", TENANT_A)


def test_no_principal_or_an_invalid_one_is_rejected(setup):
    client, tokens, rejections, _ = setup
    problem(get(client, "/api/v1/data-readiness/reports"), 401)
    problem(get(client, "/api/v1/data-readiness/reports", "garbage"), 401)
    problem(get(client, "/api/v1/data-readiness/reports", tokens.tenant_token(TENANT_A, "release-assurance")), 401)
    problem(get(client, "/api/v1/data-readiness/reports", Tokens().tenant_token(TENANT_A, AUD)), 401)
    r = client.get("/api/v1/data-readiness/reports", headers=[("authorization", "Bearer " + tokens.tenant_token(TENANT_A, AUD)),
                                                                ("authorization", "Bearer " + tokens.tenant_token(TENANT_B, AUD))])
    problem(r, 401)
    assert [x.kind for x in rejections] == ["UNAUTHENTICATED"] * 5


def test_a_tenant_header_that_differs_from_the_principal_is_rejected(setup):
    client, tokens, rejections, _ = setup
    problem(get(client, "/api/v1/data-readiness/reports", tokens.tenant_token(TENANT_A, AUD), [TENANT_B]), 403)
    problem(get(client, "/api/v1/data-readiness/reports", tokens.tenant_token(TENANT_A, AUD), [TENANT_A, TENANT_B]), 403)
    assert [(x.kind, x.principal_tenant, x.claimed_tenant) for x in rejections] == [("TENANT_MISMATCH", TENANT_A, TENANT_B)] * 2


def test_a_principal_with_no_tenant_cannot_call_a_tenant_route(setup):
    client, tokens, rejections, _ = setup
    problem(get(client, "/api/v1/data-readiness/reports", tokens.operator_token(TENANT_A, AUD)), 403)
    assert [x.kind for x in rejections] == ["NO_TENANT"]


def test_an_operator_reaches_an_admin_route_and_the_target_is_never_the_caller_tenant(setup):
    client, tokens, rejections, seen = setup
    r = get(client, f"/admin/v1/layout-cache/{TENANT_B}", tokens.operator_token(TENANT_B, AUD))
    assert r.status_code == 200 and r.json() == {"target": TENANT_B, "tenantIsNone": True}
    assert seen["tenant_read"] == "refused" and rejections == []


def test_tenant_principals_and_mismatched_targets_cannot_call_admin_routes(setup):
    client, tokens, rejections, _ = setup
    problem(get(client, f"/admin/v1/layout-cache/{TENANT_A}", tokens.tenant_token(TENANT_A, AUD)), 403)
    problem(get(client, f"/admin/v1/layout-cache/{TENANT_A}", tokens.operator_token(TENANT_B, AUD)), 403)
    problem(get(client, f"/admin/v1/layout-cache/{TENANT_A}", tokens.operator_token(None, AUD)), 403)
    problem(get(client, f"/admin/v1/layout-cache/{TENANT_A}", tokens.operator_token(TENANT_A, AUD), [TENANT_A]), 403)
    assert [x.kind for x in rejections] == ["NOT_OPERATOR", "NOT_OPERATOR", "NOT_OPERATOR", "TENANT_MISMATCH"]


def test_an_in_process_cross_context_call_with_a_mismatched_tenant_is_rejected():
    tokens = Tokens()
    principal = tokens.verifier().verify(tokens.tenant_token(TENANT_A, AUD), AUD)
    assert receive_in_process(principal, TENANT_A, "legacy-integration").tenant_id == uuid.UUID(TENANT_A)
    with pytest.raises(TenantMismatchError):
        receive_in_process(principal, TENANT_B, "legacy-integration")
    with pytest.raises(MissingTenantError):
        receive_in_process(tokens.verifier().verify(tokens.operator_token(TENANT_A, AUD), AUD), TENANT_A, "legacy-integration")
    with pytest.raises(TenantMismatchError):
        require_same_tenant(principal, TENANT_B, "event tenantId")
    with pytest.raises(TenantMismatchError):
        require_authorized({TENANT_A}, TENANT_B)
    require_authorized({uuid.UUID(TENANT_A)}, TENANT_A)

TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
def test_admin_rejections_carry_the_instance_and_the_trace_id_and_tenant_rejections_do_not(setup):
    # Task 6.15: contracts/openapi/admin.yaml requires detail, instance and traceId on admin problems.
    client, tokens, _, _ = setup
    path = f"/admin/v1/layout-cache/{TENANT_A}"
    body = problem(client.get(path, headers={"authorization": f"Bearer {tokens.tenant_token(TENANT_A, AUD)}", "traceparent": TRACEPARENT}), 403)
    assert (body["instance"], body["traceId"], bool(body["detail"])) == (path, "0af7651916cd43dd8448eb211c80319c", True)
    body = problem(get(client, path), 401)
    assert body["instance"] == path and len(body["traceId"]) == 32 and int(body["traceId"], 16) != 0, "a new trace id without traceparent"
    body = problem(client.get(path, headers={"traceparent": "00-" + "0" * 32 + "-b7ad6b7169203331-01"}), 401)
    assert body["traceId"] != "0" * 32
    tenant = problem(get(client, "/api/v1/data-readiness/reports"), 401)
    assert "instance" not in tenant and "traceId" not in tenant
def test_an_admin_rejection_whose_audit_write_fails_is_503_and_a_tenant_one_still_raises():
    from tokens import Tokens as T
    tokens = T()
    def failing(_rejection):
        raise RuntimeError("the audit outbox is down")
    app = FastAPI()
    @app.get("/admin/v1/layout-cache/{tenant_id}")
    def layout_cache(tenant_id: str):
        return {}
    @app.get("/api/v1/data-readiness/reports")
    def reports():
        return {}
    app.add_middleware(PrincipalMiddleware, verifier=tokens.verifier(), audience=AUD, listener=failing)
    client = TestClient(app, raise_server_exceptions=False)
    r = get(client, f"/admin/v1/layout-cache/{TENANT_A}", tokens.tenant_token(TENANT_A, AUD))
    assert r.status_code == 503 and r.headers["content-type"] == "application/problem+json"
    assert r.json()["type"].endswith("/service-unavailable") and r.json()["instance"] == f"/admin/v1/layout-cache/{TENANT_A}"
    assert get(client, "/api/v1/data-readiness/reports").status_code == 500, "tenant routes keep their behaviour"
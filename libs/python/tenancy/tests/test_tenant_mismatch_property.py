"""Task 4.10 property tests (Hypothesis, 100 examples each) of Property 31 for the ASGI middleware and the in-process
and event re-checks: for a verified principal of any tenant and any tenant identifier that differs from it, the call is
rejected and the handler, the only writer of the probe state, never runs. Events through the inbox consumer are covered
in libs/python/events (test_tenant_mismatch_event_property.py); gRPC is Java only. All data is fictional."""
from __future__ import annotations

# Feature: autoreliance-phase1-foundation-release-wedge, Property 31: Tenant mismatch is rejected

import uuid

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from hypothesis import given, settings
from hypothesis import strategies as st

from autoreliance_tenancy import (PrincipalMiddleware, TenantMismatchError, context, receive_in_process, require_same_tenant)
from tokens import Tokens

AUD = "data-readiness"
TOKENS = Tokens()
STATE: list[str] = []
REJECTIONS: list = []

app = FastAPI()


@app.post("/api/v1/data-readiness/ingestions")
def ingest():
    STATE.append(f"http {context.require_tenant_id()}")
    return {"accepted": True}


app.add_middleware(PrincipalMiddleware, verifier=TOKENS.verifier(), audience=AUD, open_paths=set(), listener=REJECTIONS.append)
CLIENT = TestClient(app)

tenants = st.uuids(version=4).map(str)


@st.composite
def mismatches(draw):
    own = draw(tenants)
    variant = draw(st.sampled_from(["other", "upper", "truncated"]))
    claimed = {"other": draw(tenants.filter(lambda t: t != own)), "upper": own.upper(), "truncated": own[:35]}[variant]
    return own, claimed


@settings(max_examples=100, deadline=None)
@given(case=mismatches())
def test_an_http_tenant_header_that_differs_from_the_principal_is_rejected(case):
    own, claimed = case
    STATE.clear()
    REJECTIONS.clear()
    r = CLIENT.post("/api/v1/data-readiness/ingestions",
                    headers={"authorization": f"Bearer {TOKENS.tenant_token(own, AUD)}", "x-tenant-id": claimed})
    assert r.status_code == 403 and r.headers["content-type"] == "application/problem+json"
    assert STATE == [], "no state change"
    [rejection] = REJECTIONS
    assert (rejection.kind, rejection.claimed_tenant) == ("TENANT_MISMATCH", claimed)


@settings(max_examples=100, deadline=None)
@given(case=mismatches())
def test_an_in_process_call_or_event_tenant_that_differs_from_the_principal_is_rejected(case):
    own, claimed = case
    principal = TOKENS.verifier().verify(TOKENS.tenant_token(own, AUD), AUD)
    with pytest.raises(TenantMismatchError):
        receive_in_process(principal, claimed, "legacy-integration")
    with pytest.raises(TenantMismatchError):
        require_same_tenant(principal, claimed, "event tenantId")
    assert str(principal.tenant_id) == own and uuid.UUID(own)

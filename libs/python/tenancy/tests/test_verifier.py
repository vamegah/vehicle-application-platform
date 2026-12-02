"""Unit tests of Internal_Principal verification (task 4.4b): valid, expired, tampered, wrong audience, and claim rules."""
from __future__ import annotations

import base64
import json
import time
import uuid

import pytest

from autoreliance_tenancy import OperatorPrincipal, PrincipalVerificationError, Reason, TenantPrincipal
from autoreliance_tenancy.verifier import CLOCK_SKEW, MAX_LIFETIME, MAX_TOKEN_LENGTH
from tokens import TENANT_A, TENANT_B, TRACE_ID, Tokens, b64, operator_claims, tenant_claims

AUD = "data-readiness"


@pytest.fixture
def tokens():
    return Tokens()


def rejects(verifier, token, reason: Reason):
    with pytest.raises(PrincipalVerificationError) as e:
        verifier.verify(token, AUD)
    assert e.value.reason is reason, str(e.value)


def test_a_valid_tenant_principal_carries_its_tenant_and_roles(tokens):
    p = tokens.verifier().verify(tokens.tenant_token(TENANT_A, AUD), AUD)
    assert isinstance(p, TenantPrincipal)
    assert p.tenant_id == uuid.UUID(TENANT_A) and p.roles == {"data-engineer"} and p.trace_id == TRACE_ID and p.audience == AUD


def test_an_audience_array_that_names_the_context_is_accepted(tokens):
    c = tenant_claims(TENANT_A, AUD)
    c["aud"] = ["legacy-integration", AUD]
    assert isinstance(tokens.verifier().verify(tokens.sign(c), AUD), TenantPrincipal)


def test_a_valid_operator_principal_exposes_only_the_separate_target(tokens):
    p = tokens.verifier().verify(tokens.operator_token(TENANT_B, AUD), AUD)
    assert isinstance(p, OperatorPrincipal) and not isinstance(p, TenantPrincipal)
    assert p.target_tenant_id == uuid.UUID(TENANT_B) and p.operator_principal == "fictional-operator"
    assert not hasattr(p, "tenant_id")


def test_principals_cannot_be_constructed_outside_the_verifier():
    with pytest.raises(TypeError):
        TenantPrincipal("forged", frozenset({"auditor"}), uuid.UUID(TENANT_A), TRACE_ID, AUD, None)


# ---------------------------------------------------------------------- expiry

def test_an_expired_principal_is_rejected(tokens):
    c = tenant_claims(TENANT_A, AUD)
    c["iat"] -= 600
    c["exp"] = c["iat"] + 120
    rejects(tokens.verifier(), tokens.sign(c), Reason.EXPIRED)


def test_expiry_honours_the_clock_skew_and_no_more(tokens):
    token = tokens.tenant_token(TENANT_A, AUD)
    exp = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "==="))["exp"]
    assert isinstance(tokens.verifier(lambda: exp + CLOCK_SKEW).verify(token, AUD), TenantPrincipal)
    rejects(tokens.verifier(lambda: exp + CLOCK_SKEW + 1), token, Reason.EXPIRED)


def test_issued_in_the_future_or_living_too_long_is_rejected(tokens):
    future = tenant_claims(TENANT_A, AUD)
    future["iat"] += 300
    future["exp"] = future["iat"] + 60
    rejects(tokens.verifier(), tokens.sign(future), Reason.NOT_YET_VALID)
    long_lived = tenant_claims(TENANT_A, AUD)
    long_lived["exp"] = long_lived["iat"] + MAX_LIFETIME + 1
    rejects(tokens.verifier(), tokens.sign(long_lived), Reason.LIFETIME_TOO_LONG)


# ---------------------------------------------------------------------- tampering and keys

def test_a_tampered_payload_is_rejected(tokens):
    h, _, s = tokens.tenant_token(TENANT_A, AUD).split(".")
    rejects(tokens.verifier(), f"{h}.{b64(json.dumps(tenant_claims(TENANT_B, AUD)).encode())}.{s}", Reason.BAD_SIGNATURE)


def test_a_tampered_signature_is_rejected(tokens):
    token = tokens.tenant_token(TENANT_A, AUD)
    c = token[-2]
    rejects(tokens.verifier(), token[:-2] + ("B" if c == "A" else "A") + token[-1], Reason.BAD_SIGNATURE)


def test_another_key_under_the_same_kid_or_an_unknown_kid_is_rejected(tokens):
    rejects(tokens.verifier(), Tokens().tenant_token(TENANT_A, AUD), Reason.BAD_SIGNATURE)
    rejects(tokens.verifier(), Tokens("internal-principal:9").tenant_token(TENANT_A, AUD), Reason.UNKNOWN_KEY)


def test_only_eddsa_is_accepted(tokens):
    for alg in ("none", "HS256", "RS256", "ES256"):
        rejects(tokens.verifier(), tokens.sign(tenant_claims(TENANT_A, AUD), {**tokens.header(), "alg": alg}), Reason.UNSUPPORTED_ALGORITHM)
    unsigned = f"{b64(b'{\"alg\":\"none\"}')}.{b64(json.dumps(tenant_claims(TENANT_A, AUD)).encode())}."
    rejects(tokens.verifier(), unsigned, Reason.MALFORMED)


def test_an_unexpected_header_field_is_rejected(tokens):
    rejects(tokens.verifier(), tokens.sign(tenant_claims(TENANT_A, AUD), {**tokens.header(), "jku": "https://attacker.example/keys"}),
            Reason.MALFORMED)


def test_malformed_tokens_are_rejected(tokens):
    v = tokens.verifier()
    rejects(v, None, Reason.MISSING)
    rejects(v, "", Reason.MISSING)
    for bad in ("a.b", "a.b.c.d", "not json.at.all", "x" * (MAX_TOKEN_LENGTH + 1), "e30.e30.e30"):
        with pytest.raises(PrincipalVerificationError) as e:
            v.verify(bad, AUD)
        assert e.value.reason in (Reason.MALFORMED, Reason.UNSUPPORTED_ALGORITHM)


# ---------------------------------------------------------------------- audience, issuer, claims

def test_a_wrong_audience_or_issuer_is_rejected(tokens):
    rejects(tokens.verifier(), tokens.tenant_token(TENANT_A, "release-assurance"), Reason.WRONG_AUDIENCE)
    c = tenant_claims(TENANT_A, AUD)
    c["iss"] = "someone-else"
    rejects(tokens.verifier(), tokens.sign(c), Reason.WRONG_ISSUER)


@pytest.mark.parametrize("change", [
    lambda c: c.pop("tenantId"),
    lambda c: c.update(tenantId=TENANT_A.upper()),
    lambda c: c.update(targetTenantId=TENANT_B),
    lambda c: c.update(roles=["superuser"]),
    lambda c: c.update(roles=[]),
    lambda c: c.update(tenantIds=TENANT_B),
    lambda c: c.update(traceId="not-a-trace"),
    lambda c: c.update(exp="tomorrow"),
    lambda c: c.update(exp=True),
    lambda c: c.update(exp=float(int(time.time()) + 60)),
])
def test_tenant_claim_rules_fail_closed(tokens, change):
    c = tenant_claims(TENANT_A, AUD)
    change(c)
    rejects(tokens.verifier(), tokens.sign(c), Reason.INVALID_CLAIMS)


@pytest.mark.parametrize("change", [
    lambda c: c.update(tenantId=TENANT_A),
    lambda c: c.update(roles=["platform-operator", "auditor"]),
])
def test_operator_claim_rules_fail_closed(tokens, change):
    c = operator_claims(TENANT_B, AUD)
    change(c)
    rejects(tokens.verifier(), tokens.sign(c), Reason.INVALID_CLAIMS)


def test_a_duplicate_claim_is_rejected(tokens):
    claims = json.dumps(tenant_claims(TENANT_A, AUD))
    duplicated = claims[:-1] + f', "tenantId": "{TENANT_B}"}}'
    rejects(tokens.verifier(), tokens.sign_raw(json.dumps(tokens.header()), duplicated), Reason.MALFORMED)

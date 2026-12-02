"""Test minting of Internal_Principal tokens with a local Ed25519 key (the gateway signs through Vault transit)."""
from __future__ import annotations

import base64
import json
import re
import time
import uuid
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from autoreliance_tenancy import PrincipalVerifier, StaticKeys
from autoreliance_tenancy.verifier import ISSUER

TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
TRACE_ID = "0af7651916cd43dd8448eb211c80319c"
REPO = Path(__file__).resolve().parents[4]


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def tenant_claims(tenant: str, audience: str) -> dict:
    now = int(time.time())
    return {"iss": ISSUER, "aud": audience, "sub": f"fictional-user-{uuid.uuid4()}", "roles": ["data-engineer"], "tenantId": tenant,
            "traceId": TRACE_ID, "iat": now, "exp": now + 120}


def operator_claims(target: str | None, audience: str) -> dict:
    c = tenant_claims(TENANT_A, audience)
    del c["tenantId"]
    c.update(roles=["platform-operator"], sub="fictional-operator")
    if target is not None:
        c["targetTenantId"] = target
    return c


class Tokens:
    def __init__(self, kid: str = "internal-principal:1"):
        self.kid, self.key = kid, Ed25519PrivateKey.generate()

    def keys(self) -> StaticKeys:
        return StaticKeys({self.kid: self.key.public_key()})

    def verifier(self, clock=time.time) -> PrincipalVerifier:
        return PrincipalVerifier(self.keys(), clock)

    def header(self) -> dict:
        return {"alg": "EdDSA", "typ": "JWT", "kid": self.kid}

    def sign_raw(self, header_json: str, claims_json: str) -> str:
        signing_input = f"{b64(header_json.encode())}.{b64(claims_json.encode())}"
        return f"{signing_input}.{b64(self.key.sign(signing_input.encode('ascii')))}"

    def sign(self, claims: dict, header: dict | None = None) -> str:
        return self.sign_raw(json.dumps(header or self.header()), json.dumps(claims))

    def tenant_token(self, tenant: str, audience: str) -> str:
        return self.sign(tenant_claims(tenant, audience))

    def operator_token(self, target: str | None, audience: str) -> str:
        return self.sign(operator_claims(target, audience))


def compose_image(service: str) -> str:
    compose = (REPO / "platform" / "docker-compose.yml").read_text(encoding="utf-8")
    m = re.search(rf"(?m)^  {re.escape(service)}:\s*\n(?:\s+profiles:.*\n)?(?:\s+#.*\n)*\s+image:\s*(\S+)", compose)
    assert m, service
    return m.group(1)

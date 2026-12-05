"""Helpers shared by the Ingestion_Pipeline tests (task 6.7a): fictional source records, a Runtime on the Testcontainers
PostgreSQL of test_migrations, and Internal_Principal tokens signed with a local Ed25519 key. Not a test module."""
from __future__ import annotations
import base64
import json
import secrets
import time
import uuid
from contextlib import contextmanager
import psycopg
from autoreliance_api import CursorCodec
from autoreliance_tenancy import PrincipalVerifier, StaticKeys
from autoreliance_tenancy.db import TenantDb
from autoreliance_tenancy.verifier import ISSUER
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from app.data_readiness import pipeline
from app.data_readiness.ingest_schema import Batch
from app.data_readiness.resolver import EntityResolver
from app.data_readiness.runtime import Runtime
SCHEMA = "data_readiness"
TENANT_A, TENANT_B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
TRACE_ID = "0af7651916cd43dd8448eb211c80319c"
VIN_ALPHABET = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"
SOURCE = "FICTIONAL-ERP"
class Keys:
    def __init__(self):
        self._keys: dict[str, bytes] = {}
    def key(self, tenant_id: str) -> bytes:
        return self._keys.setdefault(tenant_id, secrets.token_bytes(32))
def tenant_db(db: dict) -> TenantDb:
    @contextmanager
    def connection():
        conn = psycopg.connect(host=db["host"], port=db["port"], dbname="autoreliance", user=SCHEMA, password=db["credentials"][SCHEMA])
        try:
            yield conn
        finally:
            conn.close()
    return TenantDb(connection)
class Signer:
    """Mints Internal_Principal tokens the way the gateway does, with a local key."""
    def __init__(self, kid: str = "internal-principal:1"):
        self.kid, self.key = kid, Ed25519PrivateKey.generate()
    def verifier(self) -> PrincipalVerifier:
        return PrincipalVerifier(StaticKeys({self.kid: self.key.public_key()}))
    @staticmethod
    def _b64(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")
    def token(self, tenant: str, roles=("data-engineer",), audience: str = "data-readiness", **claims) -> str:
        now = int(time.time())
        body = {"iss": ISSUER, "aud": audience, "sub": f"fictional-user-{uuid.uuid4()}", "roles": list(roles),
                **({"tenantId": tenant} if tenant is not None else {}), "traceId": TRACE_ID, "iat": now, "exp": now + 120, **claims}
        signing_input = f"{self._b64(json.dumps({'alg': 'EdDSA', 'typ': 'JWT', 'kid': self.kid}).encode())}.{self._b64(json.dumps(body).encode())}"
        return f"{signing_input}.{self._b64(self.key.sign(signing_input.encode('ascii')))}"
def runtime(db: dict, signer: Signer | None = None, enqueue=None) -> Runtime:
    keys = Keys()
    codec = CursorCodec({"k1": secrets.token_bytes(32)}, "k1")
    return Runtime(tenant_db(db), keys, EntityResolver(keys), (signer or Signer()).verifier(), enqueue or (lambda tenant, ingestion: None),
                   lambda: codec)
def ingest(rt: Runtime, tenant: str, records: list, source_system: str = SOURCE, source_type: str = "erp") -> dict:
    """Submit a batch and normalize it, as the API and a worker do; return the final Ingestion view."""
    view, pending = rt.tenant_db.in_tenant_transaction(
        tenant, lambda conn: pipeline.submit(conn, rt.keys, tenant, source_type, Batch(source_system, records)))
    if pending:
        pipeline.process(rt.tenant_db, rt.resolver, rt.keys, tenant, view["ingestionId"])
    return rt.tenant_db.in_tenant_transaction(tenant, lambda conn: pipeline.get_ingestion(conn, view["ingestionId"]))
def rows(rt: Runtime, tenant: str, sql: str, params=()) -> list:
    return rt.tenant_db.in_tenant_transaction(tenant, lambda conn: conn.execute(sql, params).fetchall())
def scalar(rt: Runtime, tenant: str, sql: str, params=()):
    return rows(rt, tenant, sql, params)[0][0]
# ------------------------------------------------------------------------------------------------ fictional records
def fictional_vin() -> str:
    return "".join(secrets.choice(VIN_ALPHABET) for _ in range(17))
def token() -> str:
    return secrets.token_hex(4).upper()
def vehicle(key: str | None = None, vin: str | None = None, **attributes) -> dict:
    return {"sourceRecordKey": key or f"FICT-VEH-{token()}", "entityType": "vehicle",
            "attributes": {"vin": vin or fictional_vin(), "modelYear": 2027, "trim": "FICTIONAL-TRIM", "plant": "FICTIONAL-PLANT",
                           "buildDate": "2026-11-02", **attributes}}
def component(key: str | None = None, **attributes) -> dict:
    t = token()
    return {"sourceRecordKey": key or f"FICT-CMP-{t}", "entityType": "component-instance",
            "attributes": {"partNumber": f"FICT-PN-{t}", "supplierBatch": f"FICT-BATCH-{t}", **attributes}}
def software(key: str | None = None, **attributes) -> dict:
    t = token()
    return {"sourceRecordKey": key or f"FICT-SW-{t}", "entityType": "software-artifact",
            "attributes": {"ecu": f"FICT-ECU-{t}", "firmwareVersion": "1.0.0", "calibrationId": f"FICT-CAL-{t}", **attributes}}
def snapshot(key: str | None = None, vin: str | None = None, **attributes) -> dict:
    t = token()
    return {"sourceRecordKey": key or f"FICT-SNAP-{t}", "entityType": "configuration-snapshot",
            "attributes": {"vehicle.vin": vin or fictional_vin(), "vehicle.modelYear": 2027, "vehicle.trim": "FICTIONAL-TRIM",
                           "vehicle.plant": "FICTIONAL-PLANT", "vehicle.buildDate": "2026-11-02",
                           "software.0.ecu": f"FICT-ECU-{t}-0", "software.0.firmwareVersion": "1.0.0", "software.0.calibrationId": f"FICT-CAL-{t}-0",
                           "software.1.ecu": f"FICT-ECU-{t}-1", "software.1.firmwareVersion": "2.0.0", "software.1.calibrationId": f"FICT-CAL-{t}-1",
                           "region": "FICT-EU", **attributes}}

"""Task 4.4b Testcontainers tests (the PostgreSQL and Vault images of platform/docker-compose.yml): pooled connections
never leak tenant context, a query without a tenant returns no rows and records an error, tenant A cannot read or write
tenant B's rows; and a principal signed by the Vault transit ed25519 key verifies with the keys read through hvac,
across a rotation. All data is fictional. Needs Docker."""
from __future__ import annotations

import base64
import json
import secrets
import time
import uuid
from contextlib import contextmanager

import hvac
import psycopg
import pytest
from testcontainers.core.container import DockerContainer

from autoreliance_tenancy import MissingTenantError, PrincipalVerificationError, PrincipalVerifier, Reason, TenantPrincipal, context
from autoreliance_tenancy.db import TenantDb
from autoreliance_tenancy.keys import VaultTransitKeys
from tokens import REPO, TENANT_A, TENANT_B, Tokens, b64, compose_image, tenant_claims

SCHEMA = "data_readiness"
LOGIN_ROLES = ("data_readiness", "legacy_integration", "integration", "configuration", "release", "audit", "audit_app",
               "data_readiness_relay", "legacy_integration_relay", "integration_relay", "configuration_relay", "release_relay")


@pytest.fixture(scope="module")
def pg():
    creds = {r: secrets.token_hex(16) for r in LOGIN_ROLES}
    c = (DockerContainer(compose_image("postgres")).with_env("POSTGRES_DB", "autoreliance").with_env("POSTGRES_USER", "postgres")
         .with_env("POSTGRES_PASSWORD", secrets.token_hex(16))
         .with_volume_mapping(str(REPO / "platform" / "postgres" / "bootstrap"), "/bootstrap", "ro").with_exposed_ports(5432))
    c.start()
    try:
        deadline = time.monotonic() + 120
        while c.exec(["pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-d", "autoreliance"]).exit_code != 0:
            assert time.monotonic() < deadline
            time.sleep(1)
        cmd = ["psql", "-v", "ON_ERROR_STOP=1", "--no-psqlrc", "-q", "-h", "127.0.0.1", "-U", "postgres", "-d", "autoreliance"]
        for role, value in creds.items():
            cmd += ["-v", f"{role}_password={value}"]
        result = c.exec(cmd + ["-f", "/bootstrap/bootstrap.sql"])
        assert result.exit_code == 0, result.output.decode(errors="replace")
        conn = psycopg.connect(host=c.get_container_host_ip(), port=int(c.get_exposed_port(5432)), dbname="autoreliance",
                               user=SCHEMA, password=creds[SCHEMA], autocommit=True)
        with conn.transaction():
            conn.execute("CREATE TABLE data_readiness.tenancy_probe (id uuid PRIMARY KEY, tenant_id uuid NOT NULL, label text NOT NULL)")
            conn.execute("SELECT platform.enable_tenant_rls('data_readiness.tenancy_probe')")
        yield conn  # one physical connection, reused by every call: a pool of one
        conn.close()
    finally:
        c.stop()


@pytest.fixture(scope="module")
def db(pg):
    @contextmanager
    def pool_of_one():
        yield pg

    tdb = TenantDb(pool_of_one)
    for tenant in (TENANT_A, TENANT_B):
        tdb.in_tenant_transaction(uuid.UUID(tenant), lambda conn, t=tenant: insert(conn, t, f"fictional row of {t}"))
    return tdb


def insert(conn, tenant, label):
    conn.execute("INSERT INTO data_readiness.tenancy_probe (id, tenant_id, label) VALUES (%s, %s, %s)", (str(uuid.uuid4()), tenant, label))


def tenants_seen(conn) -> set[str]:
    return {str(r[0]) for r in conn.execute("SELECT DISTINCT tenant_id FROM data_readiness.tenancy_probe").fetchall()}


TOKENS = Tokens()


def principal(tenant) -> TenantPrincipal:
    return TOKENS.verifier().verify(TOKENS.tenant_token(tenant, "data-readiness"), "data-readiness")


def test_a_pooled_connection_carries_no_tenant_into_the_next_transaction(db, pg):
    assert db.in_transaction(principal(TENANT_A), tenants_seen) == {TENANT_A}
    with pg.transaction():
        assert pg.execute("SELECT coalesce(current_setting('app.tenant_id', true), '')").fetchone()[0] == ""
        assert tenants_seen(pg) == set(), "the same connection without a tenant sees zero rows"
    assert db.in_transaction(principal(TENANT_B), tenants_seen) == {TENANT_B}


def test_a_rolled_back_transaction_also_leaves_no_tenant(db, pg):
    def fail(conn):
        insert(conn, TENANT_A, "fictional row that is rolled back")
        raise RuntimeError("simulated failure")

    with pytest.raises(RuntimeError):
        db.in_transaction(principal(TENANT_A), fail)
    with pg.transaction():
        assert tenants_seen(pg) == set()
    assert db.in_transaction(principal(TENANT_A), lambda c: c.execute(
        "SELECT count(*) FROM data_readiness.tenancy_probe WHERE label LIKE '%rolled back'").fetchone()[0]) == 0


def test_a_query_without_tenant_context_returns_no_rows_and_records_an_error(db, caplog):
    before = db.missing_tenant_count
    assert db.query_current_tenant("SELECT label FROM data_readiness.tenancy_probe") == []
    with pytest.raises(MissingTenantError):
        db.in_current_tenant_transaction(tenants_seen)
    with pytest.raises(MissingTenantError):
        db.in_tenant_transaction(None, tenants_seen)
    with pytest.raises(MissingTenantError):
        db.in_transaction(None, tenants_seen)
    assert db.missing_tenant_count == before + 4
    assert any("refused: no verified tenant" in r.getMessage() and r.levelname == "ERROR" for r in caplog.records)


def test_the_current_request_tenant_scopes_the_query(db):
    with context.bind(principal(TENANT_B)):
        rows = db.query_current_tenant("SELECT tenant_id::text FROM data_readiness.tenancy_probe")
    assert rows and {r[0] for r in rows} == {TENANT_B}


def test_tenant_a_cannot_read_or_write_tenant_b_rows(db):
    a = principal(TENANT_A)
    assert db.in_transaction(a, lambda c: c.execute("SELECT count(*) FROM data_readiness.tenancy_probe WHERE tenant_id = %s",
                                                    (TENANT_B,)).fetchone()[0]) == 0
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        db.in_transaction(a, lambda c: insert(c, TENANT_B, "fictional forged row"))
    assert db.in_transaction(a, lambda c: c.execute("UPDATE data_readiness.tenancy_probe SET label = 'x' WHERE tenant_id = %s",
                                                    (TENANT_B,)).rowcount) == 0


# ---------------------------------------------------------------------- Vault transit keys through hvac

@pytest.fixture(scope="module")
def vault():
    root = str(uuid.uuid4())
    c = (DockerContainer(compose_image("vault")).with_env("VAULT_DEV_ROOT_TOKEN_ID", root)
         .with_env("VAULT_DEV_LISTEN_ADDRESS", "0.0.0.0:8200").with_exposed_ports(8200))
    c.start()
    try:
        client = hvac.Client(url=f"http://{c.get_container_host_ip()}:{c.get_exposed_port(8200)}", token=root)
        deadline = time.monotonic() + 60
        while True:
            try:
                if client.sys.is_initialized():
                    break
            except Exception:  # noqa: BLE001 - not listening yet
                pass
            assert time.monotonic() < deadline, "Vault did not start"
            time.sleep(1)
        client.sys.enable_secrets_engine("transit", path="transit")
        client.secrets.transit.create_key(name="internal-principal", key_type="ed25519")
        yield client
    finally:
        c.stop()


def sign_with_vault(client, claims) -> str:
    """Signs like the gateway: transit/sign over the JWS signing input; the signature is vault:v<N>:<base64>."""
    latest = client.secrets.transit.read_key(name="internal-principal")["data"]["latest_version"]
    header = {"alg": "EdDSA", "typ": "JWT", "kid": f"internal-principal:{latest}"}
    signing_input = f"{b64(json.dumps(header).encode())}.{b64(json.dumps(claims).encode())}"
    sig = client.secrets.transit.sign_data(name="internal-principal",
                                           hash_input=base64.b64encode(signing_input.encode("ascii")).decode())["data"]["signature"]
    assert sig.startswith(f"vault:v{latest}:")
    return f"{signing_input}.{b64(base64.b64decode(sig.rsplit(':', 1)[1]))}"


def test_a_vault_signed_principal_verifies_with_keys_read_through_hvac_across_a_rotation(vault):
    verifier = PrincipalVerifier(VaultTransitKeys(vault, min_refresh=0))
    v1 = sign_with_vault(vault, tenant_claims(TENANT_A, "data-readiness"))
    assert isinstance(verifier.verify(v1, "data-readiness"), TenantPrincipal)
    vault.secrets.transit.rotate_key(name="internal-principal")
    v2 = sign_with_vault(vault, tenant_claims(TENANT_A, "data-readiness"))
    assert v2.split(".")[0] != v1.split(".")[0]
    assert isinstance(verifier.verify(v2, "data-readiness"), TenantPrincipal), "the new version is fetched on first use"
    assert isinstance(verifier.verify(v1, "data-readiness"), TenantPrincipal), "the previous version still verifies"


def test_a_locally_signed_token_under_a_vault_kid_is_rejected(vault):
    verifier = PrincipalVerifier(VaultTransitKeys(vault))
    for token, reason in ((Tokens("internal-principal:1").tenant_token(TENANT_A, "data-readiness"), Reason.BAD_SIGNATURE),
                          (Tokens("another-key:1").tenant_token(TENANT_A, "data-readiness"), Reason.UNKNOWN_KEY)):
        with pytest.raises(PrincipalVerificationError) as e:
            verifier.verify(token, "data-readiness")
        assert e.value.reason is reason

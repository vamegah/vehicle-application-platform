"""Task 1.2 scripted smoke test of platform/docker-compose.yml. Needs Docker, platform/.env, and boto3.

    python platform/scripts/init-env.py
    pip install -r platform/tests/requirements.txt
    AR_COMPOSE_SMOKE=1 python -m unittest discover -s platform/tests -p "test_compose_smoke.py" -v

The test starts the stack (`docker compose up -d`), waits for every health check, and leaves it running unless
AR_COMPOSE_DOWN=1. Without AR_COMPOSE_SMOKE=1 it is skipped; CI sets it and fails on any skip.
S3 checks use raw boto3 requests (no platform adapter) with the when-required checksum settings (ADR-013).
"""
from __future__ import annotations

import base64
import json
import os
import re
import secrets
import subprocess
import sys
import time
import unittest
import urllib.error
import urllib.request
import uuid
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
REPO = PLATFORM.parent
ENV_FILE = PLATFORM / ".env"
TENANT_A = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
TENANT_B = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
RAW, TEXT = "autoreliance-raw-dev", "autoreliance-text-dev"
INFRA = {"postgres", "kafka", "neo4j", "redis", "garage", "vault", "otel-collector", "prometheus", "grafana"}
CORE = {"postgres", "kafka", "kafka-init", "vault", "vault-init"}
# Deployables (task 1.6, ADR-005): profile -> services, and each service's contracted routes on its host port.
DEPLOYABLE_GROUPS = {
    "data-platform": ["data-readiness-api", "data-readiness-worker", "data-readiness-beat", "data-readiness-consumer", "legacy-integration"],
    "integration-config": ["integration-config"],
    "release-assurance": ["release-assurance", "release-assurance-sidecar"],
    "api-gateway": ["api-gateway"],
    "audit-sink": ["audit-sink"],
    "web": ["web"],
}
DEPLOYABLE_SERVICES = {s for group in DEPLOYABLE_GROUPS.values() for s in group}
ROUTES = {
    "data-readiness-api": [(8100, "/api/v1/data-readiness/health")],
    "legacy-integration": [(8101, "/api/v1/legacy-integration/health")],
    "integration-config": [(8102, "/api/v1/integration-intelligence/health"), (8102, "/api/v1/configuration-assurance/health")],
    "release-assurance": [(8103, "/api/v1/release-assurance/health")],
    "release-assurance-sidecar": [(8104, "/api/v1/release-assurance/internal/sidecar-health")],
    "api-gateway": [(8106, "/api/v1/api-gateway/health")],
    "audit-sink": [(8105, "/api/v1/audit/health")],
    "web": [(3001, "/")],
}
LONG_RUNNING = INFRA | DEPLOYABLE_SERVICES
WITH_HEALTHCHECK = LONG_RUNNING - {"otel-collector"}
ONE_SHOT = {"vault-init", "garage-bootstrap", "kafka-init", "data-readiness-migrate"}  # kafka-init and data-readiness-migrate: task 6.11
VAULT = "http://127.0.0.1:8200"
SECRET_PATTERNS = {
    "private key": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "AWS access key id": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "Vault service token": re.compile(r"\bhvs\.[A-Za-z0-9_-]{20,}\b"),
    "Garage access key id": re.compile(r"\bGK[0-9a-f]{24}\b"),
}

SMOKE = os.environ.get("AR_COMPOSE_SMOKE") == "1"


def env_values() -> dict[str, str]:
    out = {}
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            out[k] = v
    return out


def compose(*args: str, check: bool = True, timeout: int = 900, env: dict | None = None) -> subprocess.CompletedProcess:
    proc = subprocess.run(["docker", "compose", *args], cwd=PLATFORM, capture_output=True, text=True,
                          encoding="utf-8", errors="replace", timeout=timeout,
                          env=None if env is None else {**os.environ, **env})
    if check and proc.returncode != 0:
        raise AssertionError(f"docker compose {' '.join(args)} failed ({proc.returncode}):\n{proc.stdout}\n{proc.stderr}")
    return proc


def service_states() -> dict[str, dict]:
    proc = compose("ps", "-a", "--format", "json")
    rows = [json.loads(l) for l in proc.stdout.splitlines() if l.strip()]
    return {r["Service"]: r for r in rows}


def http_status(url: str) -> int:
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code
    except OSError:
        return 0


def wait_for_stack(timeout: float = 600) -> None:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = service_states()
        healthy = all(last.get(s, {}).get("Health") == "healthy" for s in WITH_HEALTHCHECK)
        running = all(last.get(s, {}).get("State") == "running" for s in LONG_RUNNING)
        done = all(last.get(s, {}).get("State") == "exited" for s in ONE_SHOT)
        failed = [s for s in ONE_SHOT if last.get(s, {}).get("State") == "exited" and last[s].get("ExitCode") != 0]
        if failed:
            logs = compose("logs", *failed, check=False).stdout
            raise AssertionError(f"one-shot job failed: {failed}\n{logs}")
        if healthy and running and done and http_status("http://127.0.0.1:13133/") == 200:
            return
        time.sleep(3)
    raise AssertionError(f"stack not healthy within {timeout}s: " +
                         json.dumps({k: [v.get('State'), v.get('Health'), v.get('ExitCode')] for k, v in last.items()}))

def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")
def gateway_token(root_token: str, tenant: str, roles=("data-engineer",), audience: str = "data-readiness") -> str:
    """An Internal_Principal signed like the gateway does it: Vault transit signs the JWS signing input with the Ed25519 key."""
    version = vault_get("transit/keys/internal-principal", root_token)[1]["data"]["latest_version"]
    header = {"alg": "EdDSA", "typ": "JWT", "kid": f"internal-principal:{version}"}
    now = int(time.time())
    claims = {"iss": "autoreliance-gateway", "aud": audience, "sub": "fictional-smoke-user", "roles": list(roles), "tenantId": tenant,
              "traceId": uuid.uuid4().hex, "iat": now, "exp": now + 240}
    signing_input = f"{b64url(json.dumps(header).encode())}.{b64url(json.dumps(claims).encode())}"
    request = urllib.request.Request(f"{VAULT}/v1/transit/sign/internal-principal", method="POST", headers={"X-Vault-Token": root_token},
                                     data=json.dumps({"input": base64.b64encode(signing_input.encode("ascii")).decode()}).encode())
    with urllib.request.urlopen(request, timeout=10) as response:
        signature = json.loads(response.read())["data"]["signature"]
    return f"{signing_input}.{b64url(base64.b64decode(signature.rsplit(':', 1)[1]))}"
def data_readiness(method: str, path: str, bearer: str, body: dict | None = None) -> tuple[int, dict]:
    request = urllib.request.Request(f"http://127.0.0.1:8100{path}", method=method, headers={"Authorization": f"Bearer {bearer}", "Content-Type": "application/json"},
                                     data=None if body is None else json.dumps(body).encode())
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"{}")
def identity_events(marker: str) -> list[tuple[str, dict]]:
    """The vehicle.identity.resolved messages (key, event) of the whole topic whose vehicle trim is `marker`."""
    proc = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092", "--topic",
                   "vehicle.identity.resolved", "--from-beginning", "--timeout-ms", "8000", "--property", "print.key=true", check=False)
    found = []
    for line in proc.stdout.splitlines():
        if marker in line and "\t" in line:
            key, value = line.split("\t", 1)
            found.append((key, json.loads(value)))
    return found


def vault_get(path: str, token: str) -> tuple[int, dict]:
    req = urllib.request.Request(f"{VAULT}/v1/{path}", headers={"X-Vault-Token": token})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, {}


def s3(key_id: str, secret: str):
    import boto3
    from botocore.config import Config

    cfg = Config(request_checksum_calculation="when_required", response_checksum_validation="when_required",
                 s3={"addressing_style": "path"}, retries={"max_attempts": 2})
    return boto3.client("s3", endpoint_url="http://127.0.0.1:3900", region_name="garage", aws_access_key_id=key_id,
                        aws_secret_access_key=secret, config=cfg)


def error_code(exc) -> str:
    return exc.response.get("Error", {}).get("Code", "") + "/" + str(exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode"))
def error_detail(exc) -> str:
    """The code and the store's message, so a failed assertion shows what the store said."""
    return f"{error_code(exc)} {exc.response.get('Error', {}).get('Message', '')!r}"


@unittest.skipUnless(SMOKE, "set AR_COMPOSE_SMOKE=1 to run the compose smoke test (needs Docker)")
class ComposeSmoke(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not ENV_FILE.is_file():
            raise AssertionError("platform/.env missing: run python platform/scripts/init-env.py")
        cls.env = env_values()
        if cls.env.get("COMPOSE_PROFILES") != "all":
            raise AssertionError("platform/.env must set COMPOSE_PROFILES=all: run python platform/scripts/init-env.py --force")
        # Deployable images are built from the artifacts of `python scripts/build` (task 1.6).
        compose("up", "-d", "--build", timeout=1800)
        wait_for_stack()
        cls.li = s3(cls.env["LEGACY_INTEGRATION_ACCESS_KEY_ID"], cls.env["LEGACY_INTEGRATION_SECRET_ACCESS_KEY"])
        cls.dr = s3(cls.env["DATA_READINESS_ACCESS_KEY_ID"], cls.env["DATA_READINESS_SECRET_ACCESS_KEY"])
        cls.run_id = uuid.uuid4().hex[:12]
        cls.created: list[tuple[str, str]] = []

    @classmethod
    def tearDownClass(cls):
        for bucket, key in getattr(cls, "created", []):
            try:
                cls.li.delete_object(Bucket=bucket, Key=key)
            except Exception:
                pass
        if os.environ.get("AR_COMPOSE_DOWN") == "1":
            compose("down", "-v", check=False)

    def put(self, bucket: str, tenant: str, kind: str, body: bytes) -> str:
        key = f"{tenant}/{kind}/documents/smoke-{self.run_id}/{uuid.uuid4().hex}.{'pdf' if kind == 'raw' else 'txt'}"
        self.li.put_object(Bucket=bucket, Key=key, Body=body)
        type(self).created.append((bucket, key))
        return key

    # --------------------------------------------------------------------------------------- health

    def test_01_every_component_is_healthy_and_init_jobs_succeeded(self):
        states = service_states()
        for s in WITH_HEALTHCHECK:
            with self.subTest(service=s):
                self.assertEqual(states[s]["Health"], "healthy")
        for s in ONE_SHOT:
            with self.subTest(job=s):
                self.assertEqual((states[s]["State"], states[s]["ExitCode"]), ("exited", 0))
        self.assertEqual(http_status("http://127.0.0.1:13133/"), 200, "otel-collector health_check extension")

    # --------------------------------------------------------------------------------------- Vault

    def test_02_vault_kv_mount_is_version_2_and_transit_is_enabled(self):
        status, body = vault_get("sys/mounts", self.env["VAULT_DEV_ROOT_TOKEN"])
        self.assertEqual(status, 200)
        mounts = body.get("data", body)
        self.assertEqual(mounts["kv/"]["type"], "kv")
        self.assertEqual(mounts["kv/"]["options"]["version"], "2", "the kv mount must be KV version 2 (ADR-021)")
        self.assertEqual(mounts["transit/"]["type"], "transit")

    def test_03_transit_key_per_seed_tenant_and_signing_key(self):
        token = self.env["VAULT_DEV_ROOT_TOKEN"]
        for tenant in (TENANT_A, TENANT_B):
            with self.subTest(tenant=tenant):
                self.assertEqual(vault_get(f"transit/keys/tenant-{tenant}", token)[0], 200)
        status, body = vault_get("transit/keys/internal-principal", token)
        self.assertEqual(status, 200)
        self.assertEqual(body["data"]["type"], "ed25519")

    def test_04_redis_connection_strings_are_two_paths_on_the_one_local_instance(self):
        token = self.env["VAULT_DEV_ROOT_TOKEN"]
        broker = vault_get("kv/data/platform/redis/broker", token)[1]["data"]["data"]["url"]
        cache = vault_get("kv/data/platform/redis/cache", token)[1]["data"]["data"]["url"]
        self.assertNotEqual(broker, cache)
        self.assertTrue(broker.endswith("@redis:6379/0"))
        self.assertTrue(cache.endswith("@redis:6379/1"))

    def test_05a_cursor_signing_key(self):
        # Task 4.8: a random 32-byte HMAC key for list cursors, generated by vault-init (never in .env).
        import base64
        data = vault_get("kv/data/platform/api/cursor-signing", self.env["VAULT_DEV_ROOT_TOKEN"])[1]["data"]["data"]
        self.assertEqual(data["kid"], "k1")
        self.assertEqual(len(base64.b64decode(data["key"], validate=True)), 32)

    def test_05c_identity_keys_are_per_tenant(self):
        # Task 6.2: a random 32-byte HMAC key per seed tenant for the Entity_Resolver, generated by vault-init.
        import base64
        keys = [vault_get(f"kv/data/tenants/{t}/identity/hmac", self.env["VAULT_DEV_ROOT_TOKEN"])[1]["data"]["data"]["key"]
                for t in (TENANT_A, TENANT_B)]
        self.assertNotEqual(keys[0], keys[1])
        for key in keys:
            self.assertEqual(len(base64.b64decode(key, validate=True)), 32)

    def test_05b_data_readiness_token_reads_only_its_own_paths(self):
        # Task 6.1: the per-service token from vault-init reads the broker and its database credentials, not the cache.
        token = compose("exec", "-T", "data-readiness-worker", "cat", "/vault-token/data-readiness").stdout.strip()
        self.assertTrue(token)
        for path in ("kv/data/platform/redis/broker", "kv/data/platform/postgres/data_readiness",
                     "kv/data/platform/postgres/data_readiness_relay", f"kv/data/tenants/{TENANT_A}/identity/hmac",
                     f"kv/data/tenants/{TENANT_B}/identity/hmac", "transit/keys/internal-principal", "kv/data/platform/api/cursor-signing",
                     # Task 6.12b: the read-only object-store adapter reads the settings, its own credential, and the layout entry.
                     "kv/data/platform/storage/settings", f"kv/data/tenants/{TENANT_A}/storage/data-readiness",
                     f"kv/data/tenants/{TENANT_B}/storage/data-readiness", f"kv/data/tenants/{TENANT_A}/storage/layout",
                     f"kv/data/tenants/{TENANT_B}/storage/layout"):
            with self.subTest(path=path):
                self.assertEqual(vault_get(path, token)[0], 200)
        # Task 6.7a: the transit read returns the signer's public keys (the private key never leaves Vault) and nothing else
        # of transit: another key (a tenant's) and the signing operation stay denied.
        for path in ("kv/data/platform/redis/cache", "kv/data/platform/postgres/release", f"transit/keys/tenant-{TENANT_A}",
                     f"kv/data/tenants/{TENANT_A}/storage/legacy-integration",
                     # Task 7.12b: the storage admin credential of storage-provision is readable by no service.
                     "kv/data/platform/storage/admin"):
            with self.subTest(path=path):
                self.assertEqual(vault_get(path, token)[0], 403)

    def test_05d_legacy_integration_token_reads_only_its_own_paths(self):
        # Task 7.2b: the legacy-integration token reads kv/tenants/+/connectors/*; task 7.7b: and the storage settings, its own read-write
        # storage credential, and the layout entry. Nothing of another context, and not the data-readiness credential.
        token = compose("exec", "-T", "legacy-integration", "cat", "/vault-token/legacy-integration").stdout.strip()
        self.assertTrue(token)
        root = self.env["VAULT_DEV_ROOT_TOKEN"]
        path = f"tenants/{TENANT_A}/connectors/smoke-{self.run_id}"
        request = urllib.request.Request(f"{VAULT}/v1/kv/data/{path}", method="POST", headers={"X-Vault-Token": root},
                                         data=json.dumps({"data": {"username": "fictional", "password": secrets.token_hex(8)}}).encode())
        urllib.request.urlopen(request, timeout=10).close()
        self.assertEqual(vault_get(f"kv/data/{path}", token)[0], 200)
        for allowed in ("kv/data/platform/storage/settings", f"kv/data/tenants/{TENANT_A}/storage/legacy-integration",
                        f"kv/data/tenants/{TENANT_B}/storage/legacy-integration", f"kv/data/tenants/{TENANT_A}/storage/layout",
                        f"kv/data/tenants/{TENANT_B}/storage/layout",
                        # Task 7.6: the REST API's principal verification keys and cursor key.
                        "transit/keys/internal-principal", "kv/data/platform/api/cursor-signing"):
            with self.subTest(path=allowed):
                self.assertEqual(vault_get(allowed, token)[0], 200)
        # Task 7.10: the SSE-KMS key paths are readable (404, nothing seeded: local key strategy none), not denied (403).
        for readable in (f"kv/data/tenants/{TENANT_A}/storage/kms", f"kv/data/tenants/{TENANT_B}/storage/kms", "kv/data/platform/storage/kms"):
            with self.subTest(path=readable):
                self.assertEqual(vault_get(readable, token)[0], 404)
        for denied in (f"kv/data/tenants/{TENANT_A}/storage/data-readiness", f"kv/data/tenants/{TENANT_B}/storage/data-readiness",
                       "kv/data/platform/postgres/legacy_integration", "kv/data/platform/redis/broker", f"kv/data/tenants/{TENANT_A}/identity/hmac",
                       f"transit/keys/tenant-{TENANT_A}", "kv/data/platform/storage/admin"):
            with self.subTest(path=denied):
                self.assertEqual(vault_get(denied, token)[0], 403)
    def test_05e_integration_config_token_reads_only_its_own_paths(self):
        # Task 9.4 follow-up: the deployable's token reads the Internal_Principal public keys (so its REST routes can verify a
        # principal) and, since task 9.11a, the cursor key; it is denied everything else, including the database credentials and every tenant path.
        token = compose("exec", "-T", "integration-config", "cat", "/vault-token/integration-config").stdout.strip()
        self.assertTrue(token)
        self.assertEqual(vault_get("transit/keys/internal-principal", token)[0], 200)
        # Task 9.11a: the cursor key of the paginated firmware change list.
        self.assertEqual(vault_get("kv/data/platform/api/cursor-signing", token)[0], 200)
        for path in ("kv/data/platform/postgres/integration",
                     "kv/data/platform/postgres/integration_relay", "kv/data/platform/postgres/configuration",
                     f"transit/keys/tenant-{TENANT_A}", f"kv/data/tenants/{TENANT_A}/identity/hmac",
                     f"kv/data/tenants/{TENANT_A}/storage/layout", "kv/data/platform/storage/admin"):
            with self.subTest(path=path):
                self.assertEqual(vault_get(path, token)[0], 403)
    def test_05_storage_settings_and_per_tenant_credentials(self):
        token = self.env["VAULT_DEV_ROOT_TOKEN"]
        settings = vault_get("kv/data/platform/storage/settings", token)[1]["data"]["data"]
        self.assertEqual(settings, {"endpoint": "http://garage:3900", "region": "garage", "pathStyle": "true"})
        for tenant in (TENANT_A, TENANT_B):
            for ctx, prefix in (("legacy-integration", "LEGACY_INTEGRATION"), ("data-readiness", "DATA_READINESS")):
                with self.subTest(tenant=tenant, context=ctx):
                    data = vault_get(f"kv/data/tenants/{tenant}/storage/{ctx}", token)[1]["data"]["data"]
                    self.assertEqual(data["accessKeyId"], self.env[f"{prefix}_ACCESS_KEY_ID"])
                    self.assertEqual(data["secretAccessKey"], self.env[f"{prefix}_SECRET_ACCESS_KEY"])

    def test_06_layout_metadata_has_version_and_updated_time(self):
        # ADR-021 prerequisite of the layout read-back (task 7.15): a KV v1 mount has no metadata and fails here.
        for tenant in (TENANT_A, TENANT_B):
            with self.subTest(tenant=tenant):
                status, body = vault_get(f"kv/metadata/tenants/{tenant}/storage/layout", self.env["VAULT_DEV_ROOT_TOKEN"])
                self.assertEqual(status, 200)
                self.assertGreaterEqual(body["data"]["current_version"], 1)
                self.assertRegex(body["data"]["updated_time"], r"^\d{4}-\d{2}-\d{2}T")

    def test_07_no_kms_key_is_seeded_locally(self):
        status, _ = vault_get(f"kv/data/tenants/{TENANT_A}/storage/kms", self.env["VAULT_DEV_ROOT_TOKEN"])
        self.assertEqual(status, 404)

    # --------------------------------------------------------------------------------------- Garage

    def test_08_exactly_the_two_shared_buckets_exist(self):
        out = compose("exec", "-T", "garage", "/garage", "bucket", "list").stdout
        names = set(re.findall(r"\bautoreliance-[a-z0-9-]+\b", out))
        self.assertEqual(names, {RAW, TEXT}, out)
        for name in re.findall(r"(?m)^\S+\s+(\S+)", out):
            self.assertNotRegex(name, r"[0-9a-f]{8}-[0-9a-f]{4}-", "no per-tenant bucket")

    def test_09_legacy_integration_writes_and_reads_both_buckets(self):
        for bucket, kind in ((RAW, "raw"), (TEXT, "text")):
            with self.subTest(bucket=bucket):
                body = f"fictional smoke object {kind}".encode()
                key = self.put(bucket, TENANT_A, kind, body)
                self.assertEqual(self.li.get_object(Bucket=bucket, Key=key)["Body"].read(), body)
                self.assertEqual(self.li.head_object(Bucket=bucket, Key=key)["ContentLength"], len(body))

    def dr_fresh(self):
        """A data-readiness client with a connection pool of its own. Garage answers a denied PutObject with 403 before it has read the
        request body and keeps the connection; under load the unread byte is then parsed as the start of the next request on that
        connection ("Bad request: Unknown method", or a closed connection). A denied write therefore never shares a client with
        another call (open item, 2026-12-16: reproduced against the pinned image with the container limited to 0.2 CPU)."""
        return s3(self.env["DATA_READINESS_ACCESS_KEY_ID"], self.env["DATA_READINESS_SECRET_ACCESS_KEY"])

    def test_10_data_readiness_reads_text_but_is_denied_writes_and_raw(self):
        from botocore.exceptions import ClientError

        text_key = self.put(TEXT, TENANT_A, "text", b"fictional extracted text")
        raw_key = self.put(RAW, TENANT_A, "raw", b"%PDF-1.7 fictional")
        self.assertEqual(self.dr.get_object(Bucket=TEXT, Key=text_key)["Body"].read(), b"fictional extracted text")
        denied = {
            "PutObject text": lambda: self.dr_fresh().put_object(Bucket=TEXT, Key=f"{TENANT_A}/text/documents/x/{uuid.uuid4().hex}.txt", Body=b"x"),
            "GetObject raw": lambda: self.dr.get_object(Bucket=RAW, Key=raw_key),
            "ListObjectsV2 raw": lambda: self.dr.list_objects_v2(Bucket=RAW),
        }
        for name, call in denied.items():
            with self.subTest(operation=name):
                with self.assertRaises(ClientError) as ctx:
                    call()
                self.assertTrue(error_code(ctx.exception).endswith("/403"), error_detail(ctx.exception))

    def test_11_known_dev_limitation_cross_tenant_prefix_read_is_not_denied_by_garage(self):
        # Expected result, recorded so a backend change that fixes it is noticed (ADR-020). On Garage the adapter
        # tenant-prefix check (task 7.7) and the CI cross-tenant test (task 7.9) are the only barrier. If this
        # assertion starts failing, Garage enforces prefix isolation: update the README and ADR-020.
        key = self.put(TEXT, TENANT_B, "text", b"fictional tenant B text")
        body = self.dr.get_object(Bucket=TEXT, Key=key)["Body"].read()
        self.assertEqual(body, b"fictional tenant B text",
                         "KNOWN DEV LIMITATION: Garage does not deny a cross-tenant prefix read with the shared dev key")

    # --------------------------------------------------------------------------------------- idempotency

    def test_12b_storage_provision_runs_from_the_image_and_refuses_a_tenant_without_a_dedicated_entry(self):
        # Task 7.12c: the operator command starts from the legacy-integration image (PropertiesLauncher, its Vault token on the
        # vault-ops-tokens volume, the database) and, for a FICTIONAL tenant with no layout entry, refuses before creating anything.
        tenant = str(uuid.uuid4())
        before = compose("exec", "-T", "garage", "/garage", "bucket", "list").stdout
        proc = compose("--profile", "ops", "run", "--rm", "--no-deps", "storage-provision", "--tenant", tenant, "--operator",
                       f"smoke-{self.run_id}", check=False, timeout=600)
        self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
        self.assertIn("storage-provision: refused (LAYOUT_NOT_DEDICATED)", proc.stdout + proc.stderr)
        self.assertIn(tenant, proc.stdout + proc.stderr)
        after = compose("exec", "-T", "garage", "/garage", "bucket", "list").stdout
        self.assertEqual(set(re.findall(r"\bautoreliance-[a-z0-9-]+\b", after)), set(re.findall(r"\bautoreliance-[a-z0-9-]+\b", before)))
        for secret in (self.env["GARAGE_ADMIN_TOKEN"], self.env["PG_LEGACY_INTEGRATION_PASSWORD"], self.env["VAULT_DEV_ROOT_TOKEN"]):
            self.assertNotIn(secret, proc.stdout + proc.stderr)
    def test_12_init_jobs_are_idempotent(self):
        from botocore.exceptions import ClientError

        for job in ("vault-init", "garage-bootstrap", "kafka-init", "data-readiness-migrate"):
            with self.subTest(job=job):
                proc = compose("run", "--rm", "--no-deps", job, check=False)
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        out = compose("exec", "-T", "garage", "/garage", "bucket", "list").stdout
        self.assertEqual(set(re.findall(r"\bautoreliance-[a-z0-9-]+\b", out)), {RAW, TEXT})
        with self.assertRaises(ClientError):
            self.dr_fresh().put_object(Bucket=TEXT, Key=f"{TENANT_A}/text/documents/x/{uuid.uuid4().hex}.txt", Body=b"x")

    # --------------------------------------------------------------------------------------- Kafka topics and data-readiness independence (task 6.11)

    def test_23_kafka_init_created_every_contract_topic_with_its_partitions(self):
        wanted = {}
        for line in (PLATFORM / "kafka" / "topics.txt").read_text(encoding="utf-8").splitlines():
            if line.strip() and not line.startswith("#"):
                name, partitions = line.split()
                wanted[name] = int(partitions)
        self.assertEqual(service_states()["kafka-init"]["State"], "exited")
        listed = set(compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--list").stdout.split())
        self.assertEqual(sorted(set(wanted) - listed), [], "contract topics the broker lacks")
        described = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--describe",
                            "--topic", "vehicle.identity.resolved").stdout
        self.assertIn(f"PartitionCount: {wanted['vehicle.identity.resolved']}", described)

    def ingest_to_kafka_while_stopped(self, stopped: set[str]):
        """Ingest through the data-readiness API and read the identity event from Kafka while `stopped` deployables are down."""
        root = self.env["VAULT_DEV_ROOT_TOKEN"]
        try:
            compose("stop", *sorted(stopped))
            states = service_states()
            self.assertEqual({s for s in stopped if states[s].get("State") == "running"}, set())
            for service in ("data-readiness-api", "data-readiness-worker", "data-readiness-beat", "data-readiness-consumer"):
                self.assertEqual(states[service].get("State"), "running", f"{service} must stay up")
            marker = f"FICT-TRIM-{uuid.uuid4().hex[:10].upper()}"
            vin = "".join(secrets.choice("ABCDEFGHJKLMNPRSTUVWXYZ0123456789") for _ in range(17))
            bearer = gateway_token(root, TENANT_A)
            record = {"sourceRecordKey": f"FICT-KEY-{marker}", "entityType": "vehicle",
                      "attributes": {"vin": vin, "modelYear": 2027, "trim": marker, "plant": "FICTIONAL-PLANT", "buildDate": "2026-11-02"}}
            status, body = data_readiness("POST", "/api/v1/data-readiness/ingest/erp", bearer, {"sourceSystem": f"FICT-SMOKE-{marker}", "records": [record]})
            self.assertEqual(status, 202, body)
            self.assertEqual(body["meta"]["tenantId"], TENANT_A)
            ingestion = body["data"]["ingestionId"]
            deadline = time.monotonic() + 120
            while True:  # the Celery worker normalizes it
                status, body = data_readiness("GET", f"/api/v1/data-readiness/ingestions/{ingestion}", bearer)
                if body.get("data", {}).get("status") in ("completed", "failed") or time.monotonic() > deadline:
                    break
                time.sleep(2)
            self.assertEqual((status, body["data"]["status"], body["data"]["counts"]["accepted"]), (200, "completed", 1), body)
            events, deadline = [], time.monotonic() + 150
            while not events and time.monotonic() < deadline:  # the beat schedules the outbox relay every two seconds
                events = identity_events(marker)
            self.assertEqual(len(events), 1, "exactly one identity event reached Kafka")
            key, event = events[0]
            self.assertEqual((event["tenantId"], event["eventType"], event["payload"]["entityType"], event["payload"]["change"],
                              event["payload"]["entityVersion"]), (TENANT_A, "vehicle.identity.resolved", "vehicle", "created", 1))
            self.assertEqual(key, f"{TENANT_A}:{event['payload']['canonicalId']}")
            self.assertNotIn(vin, json.dumps(event), "no raw VIN is published")
        finally:
            compose("up", "-d")
            wait_for_stack()

    def test_24_data_readiness_ingests_to_kafka_with_every_other_deployable_stopped(self):
        self.ingest_to_kafka_while_stopped(DEPLOYABLE_SERVICES - {"data-readiness-api", "data-readiness-worker", "data-readiness-beat", "data-readiness-consumer"})

    def test_25_data_readiness_ingests_to_kafka_with_only_legacy_integration_stopped(self):
        self.ingest_to_kafka_while_stopped({"legacy-integration"})

    def produce_document_event(self, event: dict) -> None:
        """Publish one document.text.extracted event to the broker through the Kafka image's console producer (key `{tenant}:{document}`)."""
        key = f"{event['tenantId']}:{event['payload']['canonicalDocumentId']}"
        proc = subprocess.run(["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server",
                               "kafka:9092", "--topic", "document.text.extracted", "--property", "parse.key=true", "--property", "key.separator=#"],
                              cwd=PLATFORM, input=f"{key}#{json.dumps(event, separators=(',', ':'))}\n", capture_output=True, text=True,
                              encoding="utf-8", errors="replace", timeout=120)
        self.assertEqual(proc.returncode, 0, proc.stderr)
    def document_event(self, tenant: str, text: str, stored: bool) -> dict:
        """A valid document.text.extracted event; with `stored`, the text is put in the shared text bucket first (as legacy-integration would)."""
        import hashlib
        doc, content = str(uuid.uuid4()), secrets.token_hex(32)
        data = text.encode("utf-8")
        text_sha = hashlib.sha256(data).hexdigest()
        now = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime())
        payload = {"canonicalDocumentId": doc, "contentSha256": content, "mediaType": "application/pdf", "sizeBytes": 2048, "pageCount": 1,
                   "textSha256": text_sha, "textSizeBytes": len(data), "extractorVersion": "fictional-extractor-1",
                   "objectStoreUri": f"s3://{RAW}/{tenant}/raw/documents/{doc}/{content}.pdf"}
        if stored:
            key = f"{tenant}/text/documents/{doc}/{text_sha}.txt"
            self.li.put_object(Bucket=TEXT, Key=key, Body=data)
            type(self).created.append((TEXT, key))
            payload["textUri"] = f"s3://{TEXT}/{key}"
        else:
            payload["extractedText"] = text
        # eventId: UUIDv5 of tenantId|canonicalDocumentId|contentSha256 in the namespace of autoreliance_events.ids (the schema checks it).
        event_id = str(uuid.uuid5(uuid.UUID("8f3fe46b-2e15-4f9a-9edc-92db17782478"), f"{tenant}|{doc}|{content}"))
        return {"eventId": event_id, "eventType": "document.text.extracted", "version": 1, "tenantId": tenant, "occurredAt": now,
                "sourceSystem": "FICTIONAL-DMS", "naturalKey": f"FICTIONAL-DMS|DOC-{doc}", "contentHash": content, "extractedAt": now, "payload": payload}
    def test_26_documents_are_consumed_into_identity_events_with_every_other_deployable_stopped(self):
        """Task 6.12b: an inline-text event and a stored-text event each produce a vehicle.identity.resolved event, with legacy-integration
        (and every other deployable except data-readiness) stopped. The text object was put beforehand; nothing calls legacy-integration."""
        try:
            compose("stop", *sorted(DEPLOYABLE_SERVICES - {"data-readiness-api", "data-readiness-worker", "data-readiness-beat", "data-readiness-consumer"}))
            states = service_states()
            self.assertEqual(states["data-readiness-consumer"].get("State"), "running")
            self.assertEqual(states["legacy-integration"].get("State"), "exited")
            markers = []
            for stored in (False, True):
                marker = f"FICT-TRIM-{uuid.uuid4().hex[:10].upper()}"
                vin = "".join(secrets.choice("ABCDEFGHJKLMNPRSTUVWXYZ0123456789") for _ in range(17))
                text = f"FICTIONAL bulletin\n\nVIN: {vin}\nModel year: 2027\nTrim: {marker}\nPlant: FICTIONAL-PLANT\nBuild date: 2026-11-02\n"
                self.produce_document_event(self.document_event(TENANT_A, text, stored))
                markers.append((marker, vin))
            for marker, vin in markers:
                events, deadline = [], time.monotonic() + 180
                while not events and time.monotonic() < deadline:
                    events = identity_events(marker)
                self.assertEqual(len(events), 1, f"exactly one identity event for {marker}")
                key, event = events[0]
                self.assertEqual((event["tenantId"], event["eventType"], event["payload"]["entityType"], event["payload"]["change"]),
                                 (TENANT_A, "vehicle.identity.resolved", "vehicle", "created"))
                self.assertEqual(key, f"{TENANT_A}:{event['payload']['canonicalId']}")
                self.assertNotIn(vin, json.dumps(event), "no raw VIN is published")
        finally:
            compose("up", "-d")
            wait_for_stack()
    SOURCE_GROUPS = {"erp.masterdata.changed": "data-readiness-erp-masterdata", "erp.purchaseorder.updated": "data-readiness-erp-purchaseorder",
                     "mes.workorder.reported": "data-readiness-mes-workorder", "mes.quality.inspection.recorded": "data-readiness-mes-quality"}
    def source_event(self, tenant: str, topic: str, tag: str) -> dict:
        """A valid event of one of the four ERP and MES topics, built as the connector does: naturalKey, the RFC 8785 contentHash of the
        payload (ASCII values, so sorted compact JSON is the same text), and the UUIDv5 eventId of tenant, type, key, hash and time."""
        import hashlib
        t = "2026-11-02T09:00:00.000Z"
        if topic == "erp.masterdata.changed":
            segments = ["FICTIONAL-SRC", "part", f"FICT-PN-{tag}", "FICT-PLANT"]
            payload = {"masterDataType": "part", "changeType": "updated", "changedAt": t, "partNumber": f"FICT-PN-{tag}"}
        elif topic == "erp.purchaseorder.updated":
            segments = ["FICTIONAL-SRC", f"FICT-PO-{tag}"]
            payload = {"purchaseOrderNumber": f"FICT-PO-{tag}", "supplierCode": "FICT-SUP", "status": "open", "updatedAt": t,
                       "lines": [{"lineNumber": 1, "partNumber": f"FICT-PN-{tag}", "supplierBatch": f"FICT-BATCH-{tag}", "quantityOrdered": 5,
                                  "quantityDelivered": 0}]}
        elif topic == "mes.workorder.reported":
            segments = ["FICTIONAL-SRC", "FICT-PLANT", f"FICT-WO-{tag}"]
            payload = {"workOrderNumber": f"FICT-WO-{tag}", "plant": "FICT-PLANT", "vin": "".join(secrets.choice("ABCDEFGHJKLMNPRSTUVWXYZ0123456789") for _ in range(17)),
                       "status": "in-progress", "reportedAt": t,
                       "installedSoftware": [{"ecu": f"FICT-ECU-{tag}", "firmwareVersion": "1.0.0", "calibrationId": f"FICT-CAL-{tag}"}]}
        else:
            segments = ["FICTIONAL-SRC", "FICT-PLANT", f"FICT-INS-{tag}"]
            payload = {"inspectionId": f"FICT-INS-{tag}", "workOrderNumber": f"FICT-WO-{tag}", "station": "FICT-STATION", "result": "pass", "inspectedAt": t}
        natural_key = "|".join(s.replace("%", "%25").replace("|", "%7C") for s in segments)
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        event_id = str(uuid.uuid5(uuid.UUID("5aebf2d8-b259-40a3-a845-8395f935e626"), f"{tenant}|{topic}|{natural_key}|{digest}|{t}"))
        return {"eventId": event_id, "eventType": topic, "version": 1, "tenantId": tenant, "occurredAt": t, "sourceSystem": "FICTIONAL-SRC",
                "naturalKey": natural_key, "contentHash": digest, "extractedAt": t, "payload": payload}
    def produce_source_event(self, event: dict) -> None:
        key = f"{event['tenantId']}:{event['naturalKey']}"
        proc = subprocess.run(["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server",
                               "kafka:9092", "--topic", event["eventType"], "--property", "parse.key=true", "--property", "key.separator=#"],
                              cwd=PLATFORM, input=f"{key}#{json.dumps(event, separators=(',', ':'))}\n", capture_output=True, text=True,
                              encoding="utf-8", errors="replace", timeout=120)
        self.assertEqual(proc.returncode, 0, proc.stderr)
    def group_lag(self, group: str) -> tuple[int, int]:
        """(records the group has committed, records still to read) over the partitions of its topic."""
        out = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka:9092", "--describe",
                      "--group", group, check=False).stdout
        committed = lag = 0
        for line in out.splitlines():
            fields = line.split()
            if len(fields) >= 6 and fields[0] == group and fields[3].isdigit():
                committed += int(fields[3])
                lag += int(fields[5]) if fields[5].isdigit() else 1
        return committed, lag
    def test_28_the_four_erp_and_mes_topics_are_consumed_with_every_other_deployable_stopped(self):
        """Task 6.13b: one valid event on each topic is consumed by its own group (committed, no lag), nothing reaches a dead-letter topic, and
        the purchase-order and work-order events produce identity events, with legacy-integration and every other deployable stopped."""
        try:
            compose("stop", *sorted(DEPLOYABLE_SERVICES - {"data-readiness-api", "data-readiness-worker", "data-readiness-beat", "data-readiness-consumer"}))
            tag = uuid.uuid4().hex[:10].upper()
            events = {topic: self.source_event(TENANT_A, topic, tag) for topic in self.SOURCE_GROUPS}
            for event in events.values():
                self.produce_source_event(event)
            deadline = time.monotonic() + 180
            pending = set(self.SOURCE_GROUPS.values())
            while pending and time.monotonic() < deadline:
                pending = {g for g in pending if self.group_lag(g)[0] < 1 or self.group_lag(g)[1] != 0}
                time.sleep(3)
            self.assertEqual(pending, set(), "every group committed its record")
            for topic, group in self.SOURCE_GROUPS.items():
                dead = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092", "--topic",
                               f"dlt.{group}", "--from-beginning", "--timeout-ms", "5000", check=False).stdout
                self.assertNotIn(events[topic]["eventId"], dead, f"{topic} was dead-lettered")
            for marker in (f"FICT-BATCH-{tag}", f"FICT-CAL-{tag}"):
                found, deadline = [], time.monotonic() + 150
                while not found and time.monotonic() < deadline:  # the worker's relay publishes the outbox
                    found = identity_events(marker)
                self.assertEqual(len(found), 1, marker)
                self.assertEqual((found[0][1]["tenantId"], found[0][1]["payload"]["change"]), (TENANT_A, "created"))
        finally:
            compose("up", "-d")
            wait_for_stack()
    def topic_has(self, topic: str, text: str) -> bool:
        proc = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092", "--topic", topic,
                       "--from-beginning", "--timeout-ms", "8000", check=False)
        return text in proc.stdout
    def test_29_the_sample_connector_delivers_the_seed_records_and_data_readiness_resolves_them(self):
        """Task 7.3a end to end: the Sample_Connector of legacy-integration delivers the FICTIONAL seed records of both seed tenants on the four
        ERP and MES topics; data-readiness consumes them and resolves the purchase-order lines with a batch to component instances and the
        installed software of the work orders to software artifacts, each published once as vehicle.identity.resolved."""
        for topic, key in (("erp.masterdata.changed", "FICTIONAL-ERP-01|part|FICT-MAT-A100"), ("erp.purchaseorder.updated", "FICTIONAL-ERP-01|FICT-PO-B4712"),
                           ("mes.workorder.reported", "FICTIONAL-MES-01|FICT-PL01|FICT-WO-A9001"),
                           ("mes.quality.inspection.recorded", "FICTIONAL-MES-01|FICT-PL01|FICT-INS-B502")):
            deadline = time.monotonic() + 180
            while not self.topic_has(topic, key) and time.monotonic() < deadline:
                time.sleep(5)
            self.assertTrue(self.topic_has(topic, key), f"{key} on {topic}")
        for tenant, marker in ((TENANT_A, "FICT-BATCH-A01"), (TENANT_B, "FICT-BATCH-B02"), (TENANT_A, "FICT-CAL-A-BCM-7"), (TENANT_B, "FICT-CAL-B-GW-2")):
            events, deadline = [], time.monotonic() + 180
            while not events and time.monotonic() < deadline:
                events = identity_events(marker)
                time.sleep(0 if events else 3)
            self.assertEqual(len(events), 1, f"exactly one identity event for {marker}")
            key, event = events[0]
            self.assertEqual((event["tenantId"], event["payload"]["change"]), (tenant, "created"))
            self.assertEqual(key, f"{tenant}:{event['payload']['canonicalId']}")
    def test_30_legacy_integration_projects_the_software_artifacts_data_readiness_resolved(self):
        """Task 7.3b: the seed work orders go legacy-integration -> Kafka -> data-readiness, which publishes the software artifacts on
        vehicle.identity.resolved; legacy-integration consumes them (group legacy-integration-identity) into its projection, per tenant."""
        def count(tenant: str, calibration: str) -> int:
            proc = self.psql_as("legacy_integration", f"BEGIN; SELECT set_config('app.tenant_id', '{tenant}', true); "
                                f"SELECT count(*) FROM legacy_integration.identity_software_artifact WHERE calibration_id = '{calibration}'; COMMIT;")
            numbers = [line for line in proc.stdout.splitlines() if line.strip().isdigit()]
            return int(numbers[-1]) if numbers else -1
        for tenant, calibration, other in ((TENANT_A, "FICT-CAL-A-BCM-7", TENANT_B), (TENANT_B, "FICT-CAL-B-GW-2", TENANT_A)):
            deadline = time.monotonic() + 240
            while count(tenant, calibration) != 1 and time.monotonic() < deadline:
                time.sleep(5)
            self.assertEqual(count(tenant, calibration), 1, f"{calibration} in the projection of its tenant")
            self.assertEqual(count(other, calibration), 0, "and not in the other tenant's")
    @staticmethod
    def fictional_pdf():
        import importlib.util
        spec = importlib.util.spec_from_file_location("fictional_pdf", PLATFORM / "tests" / "fictional_pdf.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    def test_31_a_fixture_pdf_goes_from_discovery_through_extraction_to_data_readiness(self):
        """Task 7.5c end to end: legacy-integration discovers the FICTIONAL fixture PDF of each seed tenant in its read-only mount, stores it
        in the raw bucket, extracts it with PDFBox, and publishes document.text.extracted once; data-readiness consumes it and publishes the
        vehicle it describes on vehicle.identity.resolved for that tenant. Nothing reaches dlt.legacy-integration-extraction."""
        fixtures = self.fictional_pdf()
        for tenant, key, lines in fixtures.DOCUMENTS:
            trim = next(line.split(": ", 1)[1] for line in lines if line.startswith("Trim: "))
            natural_key = f"fictional-dms|{key}"
            deadline = time.monotonic() + 240
            while not self.topic_has("document.text.extracted", natural_key) and time.monotonic() < deadline:
                time.sleep(5)
            self.assertTrue(self.topic_has("document.text.extracted", natural_key), f"{natural_key} extracted")
            events, deadline = [], time.monotonic() + 180
            while not events and time.monotonic() < deadline:
                events = identity_events(trim)
                time.sleep(0 if events else 3)
            self.assertEqual(len(events), 1, f"exactly one identity event for {trim}")
            self.assertEqual(events[0][1]["tenantId"], tenant)
            proc = self.psql_as("legacy_integration", f"BEGIN; SELECT set_config('app.tenant_id', '{tenant}', true); "
                                f"SELECT d.object_bucket || ' ' || e.status FROM legacy_integration.document d JOIN legacy_integration.document_extraction e "
                                f"USING (tenant_id, document_id, content_sha256) WHERE d.source_document_key = '{key}'; COMMIT;")
            self.assertIn(f"{RAW} extracted", proc.stdout)
        self.assertFalse(self.topic_has("dlt.legacy-integration-extraction", "service-bulletins/FICT-SB-"), "no fixture was dead-lettered")
    def test_32_legacy_integration_extracts_and_publishes_with_data_readiness_stopped(self):
        """Task 7.5c: with every data-readiness service stopped, a new FICTIONAL PDF dropped into the mounted source directory is discovered,
        extracted, and published on document.text.extracted; legacy-integration makes no call to data-readiness on its data path. Task 7.6,
        the reverse: then, with legacy-integration stopped, data-readiness starts and consumes that previously published event into
        vehicle.identity.resolved."""
        fixtures = self.fictional_pdf()
        marker = f"FICT-SMOKE-{uuid.uuid4().hex[:10].upper()}"
        directory = fixtures.FIXTURES / TENANT_A / f"smoke-{marker.lower()}"
        try:
            compose("stop", "data-readiness-api", "data-readiness-worker", "data-readiness-beat", "data-readiness-consumer")
            states = service_states()
            self.assertEqual(states["data-readiness-consumer"].get("State"), "exited")
            self.assertEqual(states["legacy-integration"].get("State"), "running")
            directory.mkdir(parents=True)
            vin = "".join(secrets.choice("ABCDEFGHJKLMNPRSTUVWXYZ0123456789") for _ in range(17))
            (directory / "notice.pdf").write_bytes(fixtures.pdf_bytes(fixtures.bulletin(marker, vin, marker)))
            deadline = time.monotonic() + 240
            while not self.topic_has("document.text.extracted", marker) and time.monotonic() < deadline:
                time.sleep(5)
            self.assertTrue(self.topic_has("document.text.extracted", marker), "extracted and published while data-readiness is stopped")
            self.assertEqual(service_states()["legacy-integration"].get("State"), "running")
            compose("stop", "legacy-integration")
            compose("start", "data-readiness-api", "data-readiness-worker", "data-readiness-beat", "data-readiness-consumer")
            states = service_states()
            self.assertEqual(states["legacy-integration"].get("State"), "exited")
            events, deadline = [], time.monotonic() + 240
            while not events and time.monotonic() < deadline:
                events = identity_events(marker)
                time.sleep(0 if events else 5)
            self.assertEqual(len(events), 1, "data-readiness consumed the event published while it was stopped")
            self.assertEqual(events[0][1]["tenantId"], TENANT_A)
        finally:
            for f in directory.glob("*"):
                f.unlink()
            if directory.exists():
                directory.rmdir()
            compose("up", "-d")
            wait_for_stack()
    def test_33_a_newly_onboarded_tenant_is_refused_until_the_rollout_and_served_after_it(self):
        # Task 7.13: the runbook flow for a new FICTIONAL seed tenant. Step 1: vault-init provisions its layout entry, credentials, and
        # identity key; the running adapters do not know it, so the smoke ingest fails closed. Step 2: legacy-integration and the
        # data-readiness consumer are recreated with the tenant in their registry (the rollout). Step 3: the smoke ingest passes.
        # The services are recreated with the committed registry afterwards.
        tenant = str(uuid.uuid4())
        seeds = re.search(r'(?m)^  SEED_TENANT_IDS: &seed-tenant-ids "([^"]+)"$', (PLATFORM / "docker-compose.yml").read_text(encoding="utf-8")).group(1)
        registry = f"{seeds} {tenant}"
        override = PLATFORM / f".onboarding-{self.run_id}.override.yml"
        override.write_text("services:\n"
                            f"  vault-init:\n    environment:\n      SEED_TENANT_IDS: \"{registry}\"\n"
                            f"  legacy-integration:\n    environment:\n      AUTORELIANCE_CONNECTORS_TENANTS: \"{registry}\"\n"
                            f"  data-readiness-consumer:\n    environment:\n      AUTORELIANCE_AUTHORIZED_TENANTS: \"{registry}\"\n",
                            encoding="utf-8")
        files = ["-f", "docker-compose.yml", "-f", override.name]
        script = REPO / "scripts" / "verify-tenant-onboarding"

        def verify(timeout: int) -> subprocess.CompletedProcess:
            return subprocess.run([sys.executable, str(script), "--tenant", tenant, "--timeout", str(timeout)], cwd=REPO, capture_output=True,
                                  text=True, encoding="utf-8", errors="replace", timeout=timeout + 120)
        try:
            compose(*files, "run", "--rm", "--no-deps", "vault-init", timeout=300)
            status, _ = vault_get(f"kv/data/tenants/{tenant}/storage/layout", self.env["VAULT_DEV_ROOT_TOKEN"])
            self.assertEqual(status, 200, "step 1 provisioned the layout entry")
            before = verify(60)
            self.assertEqual(before.returncode, 1, before.stdout + before.stderr)
            self.assertIn(f"tenant {tenant} is not served", before.stderr)
            compose(*files, "up", "-d", "--no-deps", "--force-recreate", "legacy-integration", "data-readiness-consumer", timeout=600)
            wait_for_stack()
            after = verify(300)
            self.assertEqual(after.returncode, 0, after.stdout + after.stderr)
            self.assertIn(f"tenant {tenant} is served", after.stdout)
            self.assertIn("autoreliance-raw-dev", after.stdout)
            for secret in (self.env["GARAGE_ADMIN_TOKEN"], self.env["VAULT_DEV_ROOT_TOKEN"], self.pg_secret("legacy_integration")):
                self.assertNotIn(secret, before.stdout + before.stderr + after.stdout + after.stderr)
            self.assertFalse((PLATFORM / "fixtures" / "documents" / tenant).exists(), "the transient document was removed")
        finally:
            override.unlink(missing_ok=True)
            compose("up", "-d", "--no-deps", "--force-recreate", "legacy-integration", "data-readiness-consumer", timeout=600)
            wait_for_stack()
    def test_27_the_consumer_reads_only_the_text_bucket_and_holds_no_legacy_integration_credential(self):
        env = compose("exec", "-T", "data-readiness-consumer", "env").stdout
        for needle in ("LEGACY_INTEGRATION", "legacy_integration", "SECRET_ACCESS_KEY", "ACCESS_KEY_ID"):
            self.assertNotIn(needle, env, needle)
        token = compose("exec", "-T", "data-readiness-consumer", "cat", "/vault-token/data-readiness").stdout.strip()
        self.assertEqual(vault_get(f"kv/data/tenants/{TENANT_A}/storage/legacy-integration", token)[0], 403)
        self.assertEqual(vault_get(f"kv/data/tenants/{TENANT_A}/storage/data-readiness", token)[0], 200)
    # --------------------------------------------------------------------------------------- PostgreSQL (task 1.3)

    PG_ROLES = ("data_readiness", "legacy_integration", "integration", "configuration", "release", "audit", "audit_app",
                "data_readiness_relay", "legacy_integration_relay", "integration_relay", "configuration_relay", "release_relay")

    @staticmethod
    def pg_variable(role: str) -> str:
        """Name of the platform/.env variable that holds the role's credential (PG_<ROLE>_PASSWORD)."""
        return f"PG_{role.upper()}_PASSWORD"

    def pg_secret(self, role: str) -> str:
        return self.env[self.pg_variable(role)]

    def psql_as(self, role: str, sql: str) -> subprocess.CompletedProcess:
        # `-e PGPASSWORD` without a value copies it from this process's environment: never on a command line.
        return compose("exec", "-T", "-e", "PGPASSWORD", "postgres", "psql",
                       "-h", "127.0.0.1", "-U", role, "-d", "autoreliance", "-At", "-v", "ON_ERROR_STOP=1",
                       "-c", sql, check=False, env={"PGPASSWORD": self.pg_secret(role)})

    def test_16_bootstrap_created_each_context_schema_and_login_role(self):
        for role in self.PG_ROLES:
            with self.subTest(role=role):
                own = "audit" if role == "audit_app" else role.removesuffix("_relay")
                proc = self.psql_as(role, f"SELECT has_schema_privilege('{own}', 'USAGE')")
                self.assertEqual(proc.returncode, 0, proc.stderr)
                self.assertEqual(proc.stdout.strip(), "t")
        proc = self.psql_as("legacy_integration", "SELECT has_schema_privilege('data_readiness', 'USAGE')")
        self.assertEqual(proc.stdout.strip(), "f", "contexts in data-platform must not see each other's schema")
        proc = self.psql_as("data_readiness", "SELECT extname FROM pg_extension WHERE extname = 'vector'")
        self.assertEqual(proc.stdout.strip(), "vector")

    def test_17_vault_holds_each_postgres_role_credential(self):
        for role in self.PG_ROLES:
            with self.subTest(role=role):
                status, body = vault_get(f"kv/data/platform/postgres/{role}", self.env["VAULT_DEV_ROOT_TOKEN"])
                self.assertEqual(status, 200)
                data = body["data"]["data"]
                self.assertEqual((data["username"], data["password"], data["host"], data["database"]),
                                 (role, self.pg_secret(role), "postgres", "autoreliance"))

    # --------------------------------------------------------------------------------------- Redis (task 1.7)

    def test_21_local_redis_reports_noeviction(self):
        # REDISCLI_AUTH comes from the container's own environment: never on a command line.
        proc = compose("exec", "-T", "redis", "sh", "-c", 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli CONFIG GET maxmemory-policy')
        self.assertEqual(proc.stdout.split(), ["maxmemory-policy", "noeviction"])

    def test_22_topology_check_passes_in_dev_and_fails_in_production_on_one_instance(self):
        script = PLATFORM / "scripts" / "check-redis-topology.py"
        env = {**os.environ, "VAULT_TOKEN": self.env["VAULT_DEV_ROOT_TOKEN"]}
        run = lambda profile: subprocess.run([sys.executable, str(script), "--profile", profile, "--vault-addr", VAULT],
                                             capture_output=True, text=True, env=env)
        dev, prod = run("dev"), run("production")
        self.assertEqual(dev.returncode, 0, dev.stdout + dev.stderr)
        self.assertEqual(prod.returncode, 1, "the one local Redis must fail the production profile")
        self.assertNotIn(self.env["REDIS_PASSWORD"], dev.stdout + dev.stderr + prod.stdout + prod.stderr)

    # --------------------------------------------------------------------------------------- deployables (task 1.6)

    def test_18_every_deployable_answers_its_contracted_routes(self):
        for service, routes in ROUTES.items():
            for port, path in routes:
                with self.subTest(service=service, route=path):
                    self.assertEqual(http_status(f"http://127.0.0.1:{port}{path}"), 200)

    def test_19_each_profile_starts_one_deployable_with_only_postgres_kafka_and_vault(self):
        for profile, services in DEPLOYABLE_GROUPS.items():
            with self.subTest(profile=profile):
                proc = compose("config", "--services", env={"COMPOSE_PROFILES": profile})
                # Task 6.1: data-platform also starts the one local Redis, the broker of the Celery worker and beat.
                # Task 9.1: integration-config also starts Neo4j, the Dependency_Graph store of integration-intelligence.
                expected = CORE | set(services) | ({"redis", "data-readiness-migrate"} if profile == "data-platform"
                                                   else {"neo4j"} if profile == "integration-config" else set())
                self.assertEqual(set(proc.stdout.split()), expected)

    def test_20_each_deployable_stays_healthy_while_the_others_are_stopped(self):
        try:
            compose("stop", *sorted(DEPLOYABLE_SERVICES))
            for profile, services in DEPLOYABLE_GROUPS.items():
                with self.subTest(deployable=profile):
                    compose("start", *services)
                    deadline = time.monotonic() + 180
                    while True:
                        states = service_states()
                        if all(states[s].get("Health") == "healthy" for s in services):
                            break
                        self.assertLess(time.monotonic(), deadline, f"{profile} not healthy alone: "
                                        + json.dumps({s: states[s].get("Health") for s in services}))
                        time.sleep(3)
                    others = {s for s in DEPLOYABLE_SERVICES - set(services) if states[s].get("State") == "running"}
                    self.assertEqual(others, set(), "other deployables must be stopped")
                    for service in services:
                        for port, path in ROUTES.get(service, []):
                            self.assertEqual(http_status(f"http://127.0.0.1:{port}{path}"), 200, path)
                    compose("stop", *services)
        finally:
            compose("up", "-d")
            wait_for_stack()

    # --------------------------------------------------------------------------------------- secrets

    def secret_values(self) -> dict[str, str]:
        return {k: v for k, v in self.env.items() if len(v) >= 16}

    def test_13_no_secret_in_committed_files(self):
        files = subprocess.run(["git", "ls-files", "-z"], cwd=REPO, capture_output=True, check=True).stdout.split(b"\0")
        values = self.secret_values()
        for rel in filter(None, files):
            path = REPO / rel.decode()
            if not path.is_file() or path.stat().st_size > 5_000_000:
                continue
            text = path.read_bytes().decode("utf-8", errors="replace")
            for name, value in values.items():
                self.assertNotIn(value, text, f"{name} value appears in committed file {rel.decode()}")
            for label, pattern in SECRET_PATTERNS.items():
                self.assertIsNone(pattern.search(text), f"{label} pattern in committed file {rel.decode()}")

    def test_14_no_secret_in_container_logs(self):
        # Access key IDs are identifiers, not secrets (Garage logs them per request, as AWS logs key IDs); the
        # secret keys, passwords, and tokens must never appear. Key IDs are still checked in files and images.
        logs = compose("logs", "--no-color").stdout
        values = {k: v for k, v in self.secret_values().items() if not k.endswith("_ACCESS_KEY_ID")}
        self.assertTrue(any(k.endswith("_SECRET_ACCESS_KEY") for k in values))
        for name, value in values.items():
            with self.subTest(variable=name):
                self.assertNotIn(value, logs)

    def test_15_no_secret_in_image_layers_or_image_config(self):
        refs = set(re.findall(r"(?m)^\s+image:\s*(\S+)\s*$", (PLATFORM / "docker-compose.yml").read_text(encoding="utf-8")))
        values = self.secret_values()
        for ref in refs:
            with self.subTest(image=ref):
                meta = subprocess.run(["docker", "image", "inspect", ref], capture_output=True, text=True, check=True).stdout
                hist = subprocess.run(["docker", "history", "--no-trunc", "--format", "{{.CreatedBy}}", ref],
                                      capture_output=True, text=True, check=True).stdout
                for name, value in values.items():
                    self.assertNotIn(value, meta + hist, f"{name} in image {ref}")


if __name__ == "__main__":
    unittest.main()

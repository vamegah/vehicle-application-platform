"""Task 1.2 static checks of platform/docker-compose.yml and its scripts. Standard library only; no Docker.

Run: python -m unittest discover -s platform/tests -p "test_compose_static.py"
"""
from __future__ import annotations

import importlib.util
import re
import tomllib
import unittest
from pathlib import Path

PLATFORM = Path(__file__).resolve().parents[1]
REPO = PLATFORM.parent
COMPOSE = PLATFORM / "docker-compose.yml"
LEDGER = REPO / "DEPENDENCIES.lock.md"
BOOTSTRAP = PLATFORM / "garage" / "bootstrap.sh"
VAULT_INIT = PLATFORM / "vault" / "init.sh"
GARAGE_TOML = PLATFORM / "garage" / "garage.toml"
ENV_TEMPLATE = PLATFORM / "env.template"
INIT_ENV = PLATFORM / "scripts" / "init-env.py"

PINNED_IMAGE = re.compile(r"^[a-z0-9][a-z0-9._/-]*:[A-Za-z0-9][A-Za-z0-9._-]*@sha256:[0-9a-f]{64}$")
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
SECRET_NAMES = re.compile(r"(?i)(password|secret|token)")
ONE_SHOT = {"vault-init", "garage-bootstrap", "kafka-init", "data-readiness-migrate"}  # kafka-init and data-readiness-migrate: task 6.11
CORE = {"postgres", "kafka", "kafka-init", "vault", "vault-init"}
SUPPORTING = {"neo4j", "redis", "garage", "garage-bootstrap", "otel-collector", "prometheus", "grafana"}
# Deployable services (task 1.6) -> profile; images are built locally from platform/deployables/.
DEPLOYABLES = {
    "data-readiness-api": "data-platform", "data-readiness-worker": "data-platform", "data-readiness-beat": "data-platform",
    "data-readiness-migrate": "data-platform", "data-readiness-consumer": "data-platform",
    "legacy-integration": "data-platform", "integration-config": "integration-config",
    "release-assurance": "release-assurance", "release-assurance-sidecar": "release-assurance", "api-gateway": "api-gateway",
    "audit-sink": "audit-sink", "web": "web",
}
# Task 7.12b: operator commands, never started by `up` (compose profile ops only).
OPS = {"storage-provision"}
# Task 6.1: the Celery worker and beat also need their broker, the one local Redis; the API enqueues ingestions on it (task 6.7a).
CELERY = {"data-readiness-worker", "data-readiness-beat", "data-readiness-api"}
# Task 6.12b: the document consumer needs the migrated schema but neither the broker nor the object store to start.
CONSUMER = "data-readiness-consumer"
LOCAL_IMAGE = re.compile(r"^autoreliance/[a-z0-9-]+:dev$")
DOCKERFILES = sorted((PLATFORM / "deployables").rglob("Dockerfile*"))


def compose_text() -> str:
    return COMPOSE.read_text(encoding="utf-8")


def services(text: str) -> dict[str, str]:
    """Top-level service name -> its block of text (indentation-based; the compose file uses 2-space indent)."""
    out: dict[str, str] = {}
    body = text.split("\nservices:\n", 1)[1].split("\nvolumes:\n", 1)[0]
    current = None
    for line in body.splitlines():
        m = re.match(r"^  ([a-z0-9-]+):\s*$", line)
        if m:
            current = m.group(1)
            out[current] = ""
        elif current:
            out[current] += line + "\n"
    return out


def images(text: str) -> list[str]:
    """Pulled images; locally built deployable images (autoreliance/<name>:dev) are checked through their Dockerfile."""
    return [r for r in (m.group(1).strip() for m in re.finditer(r"(?m)^\s+image:\s*(\S+)\s*$", text)) if not LOCAL_IMAGE.match(r)]


def ledger_image_rows() -> set[str]:
    rows = set()
    for line in LEDGER.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^\|[^|]+\|\s*`([^`]+@sha256:[0-9a-f]{64})`\s*\|", line)
        if m:
            rows.add(m.group(1))
    return rows


class ImagePins(unittest.TestCase):
    def test_every_image_has_a_tag_and_a_digest_and_no_latest(self):
        imgs = images(compose_text())
        self.assertGreaterEqual(len(imgs), 10)
        for ref in imgs:
            with self.subTest(image=ref):
                self.assertRegex(ref, PINNED_IMAGE)
                self.assertNotIn(":latest", ref)

    def test_every_image_equals_its_ledger_row(self):
        rows = ledger_image_rows()
        for ref in set(images(compose_text())):
            with self.subTest(image=ref):
                self.assertIn(ref, rows, "change an image only with a new dated decision and a ledger update")

    def test_garage_image_is_the_ledger_digest(self):
        garage = [r for r in images(compose_text()) if "/garage:" in r]
        self.assertEqual(garage, ["dxflrs/garage:v2.6.0@sha256:4b5a318fc9fe2fbec5d3af590eeafe05d83492e6411266fa0b9e215c20264013"])
        self.assertIn(garage[0], ledger_image_rows())

    def test_no_minio_anywhere_in_the_platform_files(self):
        for path in [COMPOSE, BOOTSTRAP, VAULT_INIT, GARAGE_TOML, ENV_TEMPLATE, INIT_ENV]:
            with self.subTest(file=path.name):
                self.assertNotRegex(path.read_text(encoding="utf-8"), r"(?i)minio")

    def test_no_seaweedfs_or_ceph_in_compose(self):
        self.assertNotRegex(compose_text(), r"(?i)seaweed|ceph")


class Services(unittest.TestCase):
    def setUp(self):
        self.svc = services(compose_text())

    def test_the_infrastructure_and_deployable_services_exist(self):
        self.assertEqual(set(self.svc), CORE | SUPPORTING | set(DEPLOYABLES) | OPS)

    def test_profiles_let_each_deployable_start_with_only_postgres_kafka_and_vault(self):
        for name in CORE:
            with self.subTest(service=name):
                self.assertNotIn("profiles:", self.svc[name])
        for name in SUPPORTING - {"redis", "neo4j"}:
            with self.subTest(service=name):
                self.assertIn("    profiles: [infra, all]\n", self.svc[name])
        self.assertIn("    profiles: [infra, data-platform, all]\n", self.svc["redis"])
        # Task 9.1 (decided by the user on 2026-12-18): integration-config also starts Neo4j, the Dependency_Graph store of
        # integration-intelligence, the way data-platform starts Redis for the Celery broker.
        self.assertIn("    profiles: [infra, integration-config, all]\n", self.svc["neo4j"])
        for name, profile in DEPLOYABLES.items():
            with self.subTest(service=name):
                self.assertIn(f"    profiles: [{profile}, all]\n", self.svc[name])
                deps = set(re.findall(r"(?m)^      ([a-z0-9-]+):\n        condition:", self.svc[name]))
                allowed = CORE | ({"redis", "data-readiness-migrate"} if name in CELERY else {"data-readiness-migrate"} if name == CONSUMER
                                  else {"neo4j"} if name == "integration-config" else set())
                self.assertTrue(deps <= allowed, f"{name} depends on {deps - allowed}")

    def test_deployables_are_built_from_platform_deployables_with_a_local_tag(self):
        for name in DEPLOYABLES:
            with self.subTest(service=name):
                block = self.svc[name]
                self.assertIn(f"    image: autoreliance/{name}:dev\n", block)
                self.assertIn("      context: ..\n", block)
                dockerfile = re.search(r"dockerfile: (\S+)", block).group(1)
                self.assertTrue(dockerfile.startswith("platform/deployables/"), dockerfile)
                self.assertTrue((REPO / dockerfile).is_file(), dockerfile)
                if name not in ONE_SHOT:  # a one-shot job exits and has no health check
                    self.assertIn("healthcheck:", block)
                else:
                    self.assertIn('    restart: "no"\n', block)

    def test_every_dockerfile_base_image_is_pinned_and_in_the_ledger(self):
        self.assertGreaterEqual(len(DOCKERFILES), 8)
        rows = ledger_image_rows()
        for path in DOCKERFILES:
            for ref in re.findall(r"(?m)^FROM\s+(\S+)", path.read_text(encoding="utf-8")):
                with self.subTest(dockerfile=path.relative_to(REPO).as_posix(), image=ref):
                    self.assertRegex(ref, PINNED_IMAGE)
                    self.assertIn(ref, rows)

    def test_every_image_runs_as_a_non_root_user(self):
        for path in DOCKERFILES:
            with self.subTest(dockerfile=path.relative_to(REPO).as_posix()):
                users = re.findall(r"(?m)^USER\s+(\S+)", path.read_text(encoding="utf-8"))
                self.assertTrue(users and users[-1] not in {"root", "0"})

    def test_every_service_has_a_memory_limit(self):
        for name, block in self.svc.items():
            with self.subTest(service=name):
                self.assertRegex(block, r"(?m)^    mem_limit: \d+[mg]$")

    def test_host_ports_bind_to_loopback_only(self):
        for m in re.finditer(r'(?m)^\s+- "([^"]+)"$', compose_text()):
            if re.fullmatch(r"[\d.]*:?\d+:\d+", m.group(1)):
                with self.subTest(port=m.group(1)):
                    self.assertTrue(m.group(1).startswith("127.0.0.1:"))

    def test_garage_admin_and_rpc_ports_are_not_published(self):
        self.assertNotRegex(self.svc["garage"], r":390[13]\"")

    def test_every_secret_comes_from_the_environment(self):
        for name, block in self.svc.items():
            for m in re.finditer(r"(?m)^\s+([A-Z][A-Z0-9_]*):\s*(.+)$", block):
                key, value = m.group(1), m.group(2).strip()
                if SECRET_NAMES.search(key) and key not in {"GF_SECURITY_ADMIN_USER"}:
                    with self.subTest(service=name, variable=key):
                        self.assertRegex(value, r"^\$\{[A-Z0-9_]+:\?\}$|^neo4j/\$\{[A-Z0-9_]+:\?\}$")

    def test_one_shot_jobs_run_after_their_dependencies_and_do_not_restart(self):
        for name in ONE_SHOT:
            with self.subTest(service=name):
                self.assertIn('restart: "no"', self.svc[name])
        self.assertIn("condition: service_healthy", self.svc["vault-init"])
        self.assertIn("vault-init:\n        condition: service_completed_successfully", self.svc["garage-bootstrap"])
        self.assertIn("garage:\n        condition: service_healthy", self.svc["garage-bootstrap"])

    def test_bootstrap_adds_no_image(self):
        vault_image = re.search(r"image:\s*(\S+)", self.svc["vault"]).group(1)
        self.assertEqual(re.search(r"image:\s*(\S+)", self.svc["garage-bootstrap"]).group(1), vault_image)
        self.assertEqual(re.search(r"image:\s*(\S+)", self.svc["vault-init"]).group(1), vault_image)

    def test_redis_is_noeviction_single_instance(self):
        self.assertIn("--maxmemory-policy noeviction", self.svc["redis"])
        self.assertIn("--maxmemory ", self.svc["redis"])

    def test_exactly_one_local_redis(self):
        # Task 1.7 (ADR-002): one local instance; the broker and cache are DB 0 and DB 1 on it.
        redis = [n for n, b in self.svc.items() if re.search(r"image:\s*redis:", b)]
        self.assertEqual(redis, ["redis"])

    def test_only_data_readiness_gets_the_broker_and_only_the_gateway_gets_the_cache(self):
        for name, block in self.svc.items():
            with self.subTest(service=name):
                broker = "AUTORELIANCE_REDIS_BROKER_VAULT_PATH: kv/platform/redis/broker" in block
                cache = "AUTORELIANCE_REDIS_CACHE_VAULT_PATH: kv/platform/redis/cache" in block
                self.assertEqual(broker, name in {"data-readiness-api"} | CELERY)
                self.assertEqual(cache, name == "api-gateway")
                self.assertNotRegex(block, r"rediss?://", "connection strings live in Vault only")

    def test_beat_runs_in_exactly_one_service_and_never_inside_the_worker_or_api(self):
        # ADR-009 (task 6.1): one beat process; worker replicas never embed beat; the API starts neither.
        beat = [n for n, b in self.svc.items() if re.search(r'command:.*"beat"', b)]
        self.assertEqual(beat, ["data-readiness-beat"])
        worker = self.svc["data-readiness-worker"]
        self.assertRegex(worker, r'command: \["celery", "-A", "app.data_readiness.worker", "worker"')
        self.assertNotRegex(worker, r'"-B"|"--beat"|"beat"')
        self.assertNotIn("command:", self.svc["data-readiness-api"])
        self.assertNotRegex(self.svc["data-readiness-beat"], r'"worker"')

    def test_data_readiness_reads_vault_with_its_own_token_file(self):
        for name in {"data-readiness-api", CONSUMER} | CELERY:
            with self.subTest(service=name):
                self.assertIn("AUTORELIANCE_VAULT_AUTH_FILE: /vault-token/data-readiness", self.svc[name])
                self.assertIn("- vault-tokens:/vault-token:ro", self.svc[name])
        self.assertIn("- vault-tokens:/vault/file", self.svc["vault-init"])
        self.assertIn("SERVICE_AUTH_DIR: /vault/file", self.svc["vault-init"])

    def test_the_document_consumer_runs_its_module_with_no_broker_and_no_legacy_integration_input(self):
        # Task 6.12b: group data-readiness-document; nothing from legacy-integration reaches it except Kafka events.
        block = self.svc[CONSUMER]
        self.assertIn('command: ["python", "-m", "app.data_readiness.consumer"]', block)
        for needle in ("AUTORELIANCE_REDIS_BROKER_VAULT_PATH", "redis", "legacy-integration", "legacy_integration", "garage"):
            self.assertNotIn(needle, block, needle)
        self.assertIn("AUTORELIANCE_DB_VAULT_PATH: kv/platform/postgres/data_readiness\n", block)
        self.assertNotIn("data_readiness_relay", block, "the consumer writes the outbox as the context role; the worker's relay publishes it")
        self.assertIn("KAFKA_BOOTSTRAP_SERVERS: kafka:9092", block)
        # The authorized tenants are the seed tenants themselves: a YAML alias of the one SEED_TENANT_IDS value, never a second copy.
        self.assertIn("AUTORELIANCE_AUTHORIZED_TENANTS: *seed-tenant-ids\n", block)
        self.assertRegex(compose_text(), r'(?m)^  SEED_TENANT_IDS: &seed-tenant-ids "[^"]+"$')
    def test_the_data_readiness_vault_policy_reads_its_own_storage_paths_and_never_the_read_write_credential(self):
        policy = VAULT_INIT.read_text(encoding="utf-8").split("vault policy write data-readiness", 1)[1].split("EOF", 2)[1]
        paths = set(re.findall(r'path "([^"]+)" \{ capabilities = \["read"\] \}', policy))
        self.assertTrue({"kv/data/platform/storage/settings", "kv/data/tenants/+/storage/data-readiness",
                         "kv/data/tenants/+/storage/layout"} <= paths)
        self.assertFalse([p for p in paths if "legacy-integration" in p or p.endswith("/storage/*") or "storage/admin" in p], paths)
        self.assertNotRegex(policy, r"create|update|delete|list|sudo")
    def test_legacy_integration_reads_vault_with_its_own_token_and_publishes_through_its_relay_role(self):
        # Task 7.2b: the connector credentials from Vault, the outbox relay to Kafka as legacy_integration_relay; no broker, no data-readiness.
        block = self.svc["legacy-integration"]
        self.assertIn("AUTORELIANCE_VAULT_AUTH_FILE: /vault-token/legacy-integration", block)
        self.assertIn("- vault-tokens:/vault-token:ro", block)
        self.assertIn("AUTORELIANCE_DB_LEGACY_INTEGRATION_RELAY_PASSWORD: ${PG_LEGACY_INTEGRATION_RELAY_PASSWORD:?}", block)
        self.assertIn("KAFKA_BOOTSTRAP_SERVERS: kafka:9092", block)
        self.assertNotIn("data-readiness", block)
        # Task 7.3a: the Sample_Connector runs for exactly the seed tenants (the one SEED_TENANT_IDS value, by alias).
        self.assertIn('AUTORELIANCE_CONNECTORS_SAMPLE_ENABLED: "true"', block)
        self.assertIn("AUTORELIANCE_CONNECTORS_TENANTS: *seed-tenant-ids\n", block)
        policy = VAULT_INIT.read_text(encoding="utf-8").split("vault policy write legacy-integration", 1)[1].split("EOF", 2)[1]
        # Task 7.7b: plus the object-store adapter's settings, its own read-write credential, and the layout entry; never the
        # data-readiness credential or the storage admin credential.
        # Task 7.6: plus the Internal_Principal public keys and the cursor key of its REST API.
        # Task 7.10: plus the per-tenant and the shared SSE-KMS key ARN of the encryption guard.
        # Open item 6: plus the metadata of the per-tenant Transit keys (read only) for the Ceph RGW key check.
        self.assertEqual(re.findall(r'path "([^"]+)" \{ capabilities = \["read"\] \}', policy),
                         ["kv/data/tenants/+/connectors/*", "kv/data/platform/storage/settings",
                          "kv/data/tenants/+/storage/legacy-integration", "kv/data/tenants/+/storage/layout",
                          "transit/keys/internal-principal", "kv/data/platform/api/cursor-signing",
                          "kv/data/tenants/+/storage/kms", "kv/data/platform/storage/kms",
                          "transit/keys/autoreliance-*"])
        self.assertNotIn("transit/sign", policy)
        self.assertNotRegex(policy, r"create|update|delete|list|sudo")
        self.assertIn("AUTORELIANCE_ENV: dev\n", block)
    def test_integration_config_reads_vault_with_its_own_token_and_only_the_principal_public_keys(self):
        # Task 9.4 follow-up: one token for the deployable; its policy reads the Internal_Principal public keys and nothing else (no
        # signing, no cursor key yet, no database or tenant path). Its relay publishes as integration_relay.
        block = self.svc["integration-config"]
        self.assertIn("VAULT_ADDR: http://vault:8200\n", block)
        self.assertIn("AUTORELIANCE_VAULT_AUTH_FILE: /vault-token/integration-config\n", block)
        self.assertIn("- vault-tokens:/vault-token:ro", block)
        self.assertIn("AUTORELIANCE_DB_INTEGRATION_RELAY_PASSWORD: ${PG_INTEGRATION_RELAY_PASSWORD:?}", block)
        policy = VAULT_INIT.read_text(encoding="utf-8").split("vault policy write integration-config -", 1)[1].split("EOF", 2)[1]
        # Task 9.11a: plus the cursor key of the paginated firmware change list.
        self.assertEqual(re.findall(r'path "([^"]+)" \{ capabilities = \[([^\]]+)\] \}', policy),
                         [("transit/keys/internal-principal", '"read"'), ("kv/data/platform/api/cursor-signing", '"read"')])
        self.assertNotIn("transit/sign", policy)
        self.assertNotRegex(policy, r"create|update|delete|list|sudo")
        self.assertIn('> "$SERVICE_AUTH_DIR/integration-config.tmp"', VAULT_INIT.read_text(encoding="utf-8"))
    def test_integration_config_runs_the_config_rule_engine_consumers_and_relay(self):
        # Task 10.2: configuration-assurance consumes for the seed tenants and relays as configuration_relay; it binds no Neo4j setting.
        block = self.svc["integration-config"]
        self.assertIn("AUTORELIANCE_CONFIGURATION_TENANTS: *seed-tenant-ids\n", block)
        self.assertIn("AUTORELIANCE_DB_CONFIGURATION_RELAY_PASSWORD: ${PG_CONFIGURATION_RELAY_PASSWORD:?}\n", block)
        self.assertNotRegex(block, r"AUTORELIANCE_NEO4J_CONFIGURATION")
    def test_integration_config_loads_the_fictional_defect_history_from_a_read_only_mount(self):
        # Task 9.9: the Risk_Predictor's FICTIONAL defect history is a dev-only seed: compose mounts it read-only into integration-config
        # and names the file; no other service mounts it, and the file is labelled fictional.
        block = self.svc["integration-config"]
        self.assertIn("- ./fixtures/defect-history:/defect-history:ro\n", block)
        self.assertIn("AUTORELIANCE_INTEGRATION_DEFECT_HISTORY_SEED_FILE: /defect-history/defect-history.fictional.csv\n", block)
        for name, other in self.svc.items():
            if name != "integration-config":
                self.assertNotIn("fixtures/defect-history", other, f"{name} mounts the defect history fixture")
        seed = (PLATFORM / "fixtures" / "defect-history" / "defect-history.fictional.csv").read_text(encoding="utf-8")
        self.assertIn("ALL DATA IS FICTIONAL", seed)
        self.assertIn("tenant_id,entity_type,name,defect_count,source_ref\n", seed)
    def test_legacy_integration_does_not_publish_the_admin_cache_port_and_its_image_carries_the_registry(self):
        # Task 7.17: the layout cache endpoint is served on the internal admin-cache port 8081 only; compose never publishes it, and
        # the image carries the layout cache registry the adapter checks its process against.
        for name in ("legacy-integration", "storage-provision"):
            with self.subTest(service=name):
                self.assertNotRegex(self.svc[name], r":8081\b", "the admin-cache port is internal only")
        dockerfile = (PLATFORM / "deployables" / "data-platform" / "Dockerfile.legacy-integration").read_text(encoding="utf-8")
        self.assertIn("COPY platform/layout-cache-registry.yaml /app/layout-cache-registry.yaml", dockerfile)
        self.assertIn("ENV AUTORELIANCE_LAYOUT_CACHE_REGISTRY=/app/layout-cache-registry.yaml", dockerfile)
    def test_storage_provision_is_an_ops_only_command_of_the_legacy_integration_image_with_its_own_token(self):
        # Task 7.12b: the second entry point of the legacy-integration jar; profile ops only (never in all), its own token on its own
        # volume, which no service mounts.
        block = self.svc["storage-provision"]
        self.assertIn("    profiles: [ops]\n", block)
        self.assertIn("    image: autoreliance/legacy-integration:dev\n", block)
        self.assertIn("-Dloader.main=com.autoreliance.legacyintegration.provision.StorageProvisionCommand", block)
        self.assertIn('"org.springframework.boot.loader.launch.PropertiesLauncher"', block)
        self.assertIn("AUTORELIANCE_VAULT_AUTH_FILE: /vault-ops-token/storage-provision", block)
        self.assertIn("- vault-ops-tokens:/vault-ops-token:ro", block)
        self.assertIn('restart: "no"', block)
        self.assertNotIn("ports:", block)
        mounts = [name for name, b in self.svc.items() if "vault-ops-tokens:" in b]
        self.assertEqual(sorted(mounts), ["storage-provision", "vault-init"])
        self.assertIn("- vault-ops-tokens:/vault/logs\n", self.svc["vault-init"])
        self.assertTrue((PLATFORM.parent / "services/legacy-integration/src/main/java/com/autoreliance/legacyintegration/provision/"
                         "StorageProvisionCommand.java").is_file())
    def test_the_storage_provision_policy_reads_the_admin_credential_and_writes_only_the_two_tenant_credentials(self):
        text = VAULT_INIT.read_text(encoding="utf-8")
        policy = text.split("vault policy write storage-provision", 1)[1].split("EOF", 2)[1]
        self.assertEqual(re.findall(r'path "([^"]+)" \{ capabilities = \[([^\]]+)\] \}', policy), [
            ("kv/data/platform/storage/admin", '"read"'), ("kv/data/platform/storage/settings", '"read"'),
            ("kv/data/tenants/+/storage/layout", '"read"'),
            ("kv/data/tenants/+/storage/legacy-integration", '"read", "create", "update"'),
            ("kv/data/tenants/+/storage/data-readiness", '"read", "create", "update"')])
        self.assertNotRegex(policy, r"delete|list|sudo|patch")
        self.assertIn('ensure_kv platform/storage/admin backend="garage" adminUrl="http://garage:3903" adminToken="${GARAGE_ADMIN_TOKEN}"', text)
        # No service policy can read the admin credential.
        for service in ("data-readiness", "legacy-integration", "integration-config"):
            with self.subTest(service=service):
                service_policy = text.split(f"vault policy write {service} -", 1)[1].split("EOF", 2)[1]
                self.assertNotIn("storage/admin", service_policy)
    def test_legacy_integration_discovers_the_fictional_fixture_documents_from_a_read_only_mount(self):
        # Task 7.5c: the directory document source over platform/fixtures/documents, mounted read-only (input only), and the 1 GiB limit
        # of the extraction design with the heap at 60 % of it.
        block = self.svc["legacy-integration"]
        self.assertIn("- ./fixtures/documents:/documents:ro\n", block)
        self.assertIn("AUTORELIANCE_DOCUMENTS_SOURCE_DIRECTORY_ROOT: /documents\n", block)
        self.assertIn("AUTORELIANCE_DOCUMENTS_SOURCE_DIRECTORY_SOURCE_SYSTEM: fictional-dms\n", block)
        self.assertRegex(block, r"(?m)^    mem_limit: 1g$")
        dockerfile = (PLATFORM / "deployables" / "data-platform" / "Dockerfile.legacy-integration").read_text(encoding="utf-8")
        self.assertIn('"-XX:MaxRAMPercentage=60"', dockerfile)
        for name, other in self.svc.items():
            if name != "legacy-integration":
                self.assertNotIn("fixtures/documents", other, f"{name} mounts the document fixtures")
    def test_the_fixture_pdfs_are_fictional_and_equal_the_generator_output(self):
        spec = importlib.util.spec_from_file_location("fictional_pdf", PLATFORM / "tests" / "fictional_pdf.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        expected = module.expected_fixtures()
        # Task 7.13: the transient onboarding-smoke document of scripts/verify-tenant-onboarding is ignored by git and not a fixture.
        committed = {p for p in (PLATFORM / "fixtures" / "documents").rglob("*") if p.is_file() and p.name != "README.md"
                     and "onboarding-smoke" not in p.parts}
        self.assertEqual(committed, set(expected), "the fixture directory holds exactly the generated PDFs")
        for path, data in expected.items():
            with self.subTest(path=path.name):
                self.assertEqual(path.read_bytes(), data, "regenerate with: python platform/tests/fictional_pdf.py --write")
                self.assertIn(b"FICTIONAL", data)
                self.assertIn(b"seed data, not real", data)
        self.assertEqual({p.relative_to(PLATFORM / "fixtures" / "documents").parts[0] for p in expected},
                         {module.TENANT_A, module.TENANT_B})
        self.assertIn("FICTIONAL", (PLATFORM / "fixtures" / "documents" / "README.md").read_text(encoding="utf-8"))
    def test_vault_redacts_dev_credentials_from_its_log(self):
        self.assertIn("Root Token:", self.svc["vault"])
        self.assertIn("[redacted]", self.svc["vault"])


class GarageConfig(unittest.TestCase):
    def test_garage_toml_matches_the_design(self):
        cfg = tomllib.loads(GARAGE_TOML.read_text(encoding="utf-8"))
        self.assertEqual(cfg["replication_factor"], 1)
        self.assertEqual(cfg["s3_api"]["s3_region"], "garage")
        self.assertEqual(cfg["s3_api"]["api_bind_addr"], "[::]:3900")
        self.assertEqual(cfg["admin"]["api_bind_addr"], "[::]:3903")
        self.assertNotIn("s3_web", cfg)
        for key in ("rpc_secret", "admin_token", "metrics_token"):
            self.assertNotIn(key, cfg)
            self.assertNotIn(key, cfg.get("admin", {}))

    def test_garage_runs_single_node_with_status_healthcheck(self):
        block = services(compose_text())["garage"]
        self.assertIn('command: ["/garage", "server", "--single-node"]', block)
        self.assertIn('test: ["CMD", "/garage", "status"]', block)
        self.assertNotIn("--default-bucket", block)


class Bootstrap(unittest.TestCase):
    def setUp(self):
        self.text = BOOTSTRAP.read_text(encoding="utf-8")

    def test_bootstrap_creates_exactly_the_two_shared_buckets(self):
        names = set(re.findall(r'^(?:RAW|TEXT)_BUCKET="([^"]+)"$', self.text, re.MULTILINE))
        self.assertEqual(names, {"autoreliance-raw-dev", "autoreliance-text-dev"})
        self.assertEqual(len(re.findall(r"ensure_bucket \"\$", self.text)), 2)

    def test_no_bucket_name_contains_a_tenant_id(self):
        for name in re.findall(r'_BUCKET="([^"]+)"', self.text):
            self.assertNotRegex(name, UUID)
        code = "\n".join(l for l in self.text.splitlines() if not l.lstrip().startswith("#"))
        self.assertNotRegex(code, r"(?i)SEED_TENANT|tenant")

    def test_data_readiness_never_gets_write_or_raw_access(self):
        self.assertIn('perm Allow "$text" "$dr" true false false', self.text)
        self.assertIn('perm Deny "$raw" "$dr" true true true', self.text)
        self.assertNotRegex(self.text, r'perm Allow "\$raw" "\$dr"')

    def test_scripts_never_trace_or_print_secrets(self):
        for path in (BOOTSTRAP, VAULT_INIT):
            text = path.read_text(encoding="utf-8")
            with self.subTest(script=path.name):
                self.assertNotRegex(text, r"(?m)^\s*set\s+-[a-z]*x")
                self.assertNotRegex(text, r'(?i)echo[^\n]*\$\{?[A-Z_]*(SECRET|TOKEN|PASSWORD)')
                self.assertIn("set -eu", text)

    def test_scripts_are_lf_only(self):
        for path in (BOOTSTRAP, VAULT_INIT):
            with self.subTest(script=path.name):
                self.assertNotIn(b"\r\n", path.read_bytes())


class LocalSecrets(unittest.TestCase):
    def test_env_template_lists_names_only(self):
        for line in ENV_TEMPLATE.read_text(encoding="utf-8").splitlines():
            if line and not line.startswith("#"):
                with self.subTest(line=line):
                    self.assertRegex(line, r"^[A-Z][A-Z0-9_]*=$")

    def test_generator_and_template_agree(self):
        spec = importlib.util.spec_from_file_location("init_env", INIT_ENV)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.assertEqual(sorted(module.generate()), sorted(module.template_names()))
        values = module.generate()
        self.assertRegex(values["LEGACY_INTEGRATION_ACCESS_KEY_ID"], r"^GK[0-9a-f]{24}$")
        self.assertRegex(values["DATA_READINESS_SECRET_ACCESS_KEY"], r"^[0-9a-f]{64}$")
        self.assertFalse(values["VAULT_DEV_ROOT_TOKEN"].startswith("hvs."))
        for name, value in values.items():
            with self.subTest(variable=name):
                self.assertFalse(value.startswith("-"))

    def test_every_compose_variable_is_in_the_template(self):
        used = set(re.findall(r"\$\{([A-Z0-9_]+):\?", compose_text()))
        names = {l.split("=", 1)[0] for l in ENV_TEMPLATE.read_text(encoding="utf-8").splitlines() if l and not l.startswith("#")}
        # COMPOSE_PROFILES is read by compose itself, not interpolated (task 1.6).
        self.assertEqual(used, names - {"COMPOSE_PROFILES"})

    def test_generated_env_file_is_ignored_by_git(self):
        self.assertIn("platform/.env", (REPO / ".gitignore").read_text(encoding="utf-8").splitlines())


if __name__ == "__main__":
    unittest.main()

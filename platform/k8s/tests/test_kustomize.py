"""Task 1.6 Kubernetes packaging tests (ADR-005, ADR-007, ADR-009, ADR-024).

Renders platform/k8s/overlays/dev and staging with `kubectl kustomize` (KUBECTL, else kubectl on PATH; a missing
kubectl fails, it never skips) and checks the rendered output, the overlays, and the repository:

  - both overlays build; every deployable is rendered from platform/k8s/base/<name>/
  - legacy-integration and data-readiness-beat have replicas 1 and strategy Recreate in every overlay, and a patch
    that raises either one is detected (fixture overlay)
  - overlays hold only resources and patches (no copied Deployment body), patching only replicas and resources
  - no Helm chart (Chart.yaml or values.yaml) exists
  - admin-cache-ingress renders in both overlays with ingress on 8081 only from the two allowed sources, and the
    pods that serve the admin-cache port carry the labels it selects

The live NetworkPolicy enforcement check on a cluster moved to task 7.15 (decided by the user on 2026-11-28).

Run: python -m unittest discover -s platform/k8s/tests -v
"""
from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

K8S = Path(__file__).resolve().parents[1]
REPO = K8S.parents[1]
OVERLAYS = ("dev", "staging")
DEPLOYABLES = ("data-platform", "integration-config", "release-assurance", "api-gateway", "audit-sink")
SINGLE_REPLICA = ("legacy-integration", "data-readiness-beat")
DATA_PLATFORM_WORKLOADS = {"data-readiness-api", "data-readiness-consumer", "data-readiness-worker", "data-readiness-beat",
                           "legacy-integration"}
ADMIN_CACHE_SERVERS = {"legacy-integration", "data-readiness-consumer"}
OVERLAY_KEYS = {"apiVersion", "kind", "resources", "patches"}
PATCHABLE = ("/spec/replicas", "/spec/template/spec/containers/")


def kubectl() -> str:
    exe = os.environ.get("KUBECTL") or shutil.which("kubectl")
    if not exe:
        raise AssertionError("kubectl not found: set KUBECTL or put kubectl (DEPENDENCIES.lock.md version) on PATH")
    return exe


def render(directory: Path) -> list[dict]:
    proc = subprocess.run([kubectl(), "kustomize", str(directory)], capture_output=True, text=True, encoding="utf-8")
    if proc.returncode != 0:
        raise AssertionError(f"kubectl kustomize {directory} failed:\n{proc.stderr}")
    return [d for d in yaml.safe_load_all(proc.stdout) if d]


def by_kind(docs: list[dict], kind: str) -> dict[str, dict]:
    return {d["metadata"]["name"]: d for d in docs if d.get("kind") == kind}


def single_replica_violations(docs: list[dict]) -> list[str]:
    deployments = by_kind(docs, "Deployment")
    out = []
    for name in SINGLE_REPLICA:
        d = deployments.get(name)
        if d is None:
            out.append(f"{name} is missing")
            continue
        if d["spec"].get("replicas") != 1:
            out.append(f"{name} has replicas {d['spec'].get('replicas')}")
        if d["spec"].get("strategy", {}).get("type") != "Recreate":
            out.append(f"{name} strategy is not Recreate")
    return out


class Rendering(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rendered = {o: render(K8S / "overlays" / o) for o in OVERLAYS}

    def test_both_overlays_build_and_contain_every_deployable(self):
        for overlay, docs in self.rendered.items():
            with self.subTest(overlay=overlay):
                parts = {d["metadata"]["labels"]["app.kubernetes.io/part-of"] for d in docs if d.get("kind") == "Deployment"}
                self.assertEqual(parts, set(DEPLOYABLES) | {"redis"})
                names = set(by_kind(docs, "Deployment"))
                self.assertTrue(DATA_PLATFORM_WORKLOADS <= names)

    def test_single_replica_workloads_stay_at_one_with_recreate(self):
        for overlay, docs in self.rendered.items():
            with self.subTest(overlay=overlay):
                self.assertEqual(single_replica_violations(docs), [])

    def test_a_patch_raising_a_single_replica_workload_is_detected(self):
        with tempfile.TemporaryDirectory(dir=K8S / "overlays") as tmp:
            for name in SINGLE_REPLICA:
                with self.subTest(workload=name):
                    Path(tmp, "kustomization.yaml").write_text(
                        "apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources:\n  - ../../base/data-platform\n"
                        f"patches:\n  - target:\n      kind: Deployment\n      name: {name}\n    patch: |-\n"
                        "      - op: replace\n        path: /spec/replicas\n        value: 2\n", encoding="utf-8")
                    self.assertIn(f"{name} has replicas 2", single_replica_violations(render(Path(tmp))))

    def test_legacy_integration_resources_match_adr_008(self):
        for overlay, docs in self.rendered.items():
            with self.subTest(overlay=overlay):
                spec = by_kind(docs, "Deployment")["legacy-integration"]["spec"]["template"]["spec"]
                self.assertEqual(spec["containers"][0]["resources"]["limits"]["memory"], "1Gi")
                tmp = [v for v in spec["volumes"] if v["name"] == "tmp"][0]
                self.assertEqual(tmp["emptyDir"]["sizeLimit"], "512Mi")
                # Task 7.5c: the heap cap and the temp directory on the emptyDir.
                env = {e["name"]: e.get("value") for e in spec["containers"][0]["env"]}
                self.assertIn("-XX:MaxRAMPercentage=60", env["JAVA_TOOL_OPTIONS"].split())
                self.assertIn("-Djava.io.tmpdir=/tmp", env["JAVA_TOOL_OPTIONS"].split())
                self.assertIn({"name": "tmp", "mountPath": "/tmp"}, spec["containers"][0]["volumeMounts"])

    def test_every_workload_runs_as_non_root_with_a_memory_limit(self):
        for overlay, docs in self.rendered.items():
            for name, d in by_kind(docs, "Deployment").items():
                with self.subTest(overlay=overlay, workload=name):
                    pod = d["spec"]["template"]["spec"]
                    self.assertTrue(pod["securityContext"]["runAsNonRoot"])
                    for c in pod["containers"]:
                        self.assertIn("memory", c["resources"]["limits"])
                        self.assertFalse(c["securityContext"]["allowPrivilegeEscalation"])

    def test_release_assurance_has_the_sidecar_container(self):
        for overlay, docs in self.rendered.items():
            with self.subTest(overlay=overlay):
                containers = by_kind(docs, "Deployment")["release-assurance"]["spec"]["template"]["spec"]["containers"]
                self.assertEqual([c["name"] for c in containers], ["release-assurance", "inference-sidecar"])

    def test_admin_cache_policy_renders_with_two_allowed_sources_on_8081_only(self):
        for overlay, docs in self.rendered.items():
            with self.subTest(overlay=overlay):
                policy = by_kind(docs, "NetworkPolicy")["admin-cache-ingress"]
                self.assertEqual(policy["apiVersion"], "networking.k8s.io/v1")
                self.assertEqual(policy["spec"]["policyTypes"], ["Ingress"])
                rule = policy["spec"]["ingress"][0]
                self.assertEqual(rule["ports"], [{"protocol": "TCP", "port": 8081}])
                self.assertEqual(len(rule["from"]), 2)
                caller, gateway = rule["from"]
                self.assertEqual(caller["podSelector"]["matchLabels"]["app.kubernetes.io/component"], "legacy-integration")
                self.assertEqual(gateway["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"], "autoreliance-gateway")
                self.assertEqual(gateway["podSelector"]["matchLabels"]["app.kubernetes.io/component"], "api-gateway")
                other = policy["spec"]["ingress"][1]
                self.assertNotIn("from", other)
                self.assertEqual([(p["port"], p.get("endPort")) for p in other["ports"]], [(1, 8080), (8082, 65535)])

    def test_admin_cache_port_is_served_only_by_the_selected_pods(self):
        for overlay, docs in self.rendered.items():
            deployments = by_kind(docs, "Deployment")
            for name, d in deployments.items():
                ports = {p["name"]: p["containerPort"] for c in d["spec"]["template"]["spec"]["containers"] for p in c.get("ports", [])}
                with self.subTest(overlay=overlay, workload=name):
                    if name in ADMIN_CACHE_SERVERS:
                        self.assertEqual(ports.get("admin-cache"), 8081)
                        labels = d["spec"]["template"]["metadata"]["labels"]
                        self.assertEqual(labels["app.kubernetes.io/part-of"], "data-platform")
                        self.assertEqual(labels["app.kubernetes.io/component"], name)
                    else:
                        self.assertNotIn("admin-cache", ports)
            gateway = deployments["api-gateway"]
            self.assertEqual(gateway["metadata"]["namespace"], "autoreliance-gateway")
            self.assertEqual(gateway["spec"]["template"]["metadata"]["labels"]["app.kubernetes.io/component"], "api-gateway")


LEDGER = REPO / "DEPENDENCIES.lock.md"
DATA_READINESS_WORKLOADS = ("data-readiness-api", "data-readiness-consumer", "data-readiness-worker", "data-readiness-beat")


def redis_conf(docs: list[dict], name: str) -> dict[str, str]:
    text = by_kind(docs, "ConfigMap")[f"{name}-config"]["data"]["redis.conf"]
    conf = {}
    for line in text.splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            key, _, value = line.partition(" ")
            conf[key] = value.strip()
    return conf


def env_names(deployment: dict) -> dict[str, str]:
    return {e["name"]: e.get("value") for c in deployment["spec"]["template"]["spec"]["containers"] for e in c.get("env", [])}


class RedisTopology(unittest.TestCase):
    """Task 1.7 (ADR-002, Req 27.1 to 27.4): two Redis instances with opposite eviction, own ACL users, Vault wiring."""

    @classmethod
    def setUpClass(cls):
        cls.rendered = {o: render(K8S / "overlays" / o) for o in OVERLAYS}

    def test_two_redis_deployments_with_opposite_eviction_policies(self):
        for overlay, docs in self.rendered.items():
            with self.subTest(overlay=overlay):
                broker, cache = redis_conf(docs, "redis-broker"), redis_conf(docs, "redis-cache")
                self.assertEqual(broker["maxmemory-policy"], "noeviction")
                self.assertEqual(broker["appendonly"], "yes")
                self.assertEqual(cache["maxmemory-policy"], "allkeys-lru")
                self.assertEqual(cache["appendonly"], "no")
                for conf in (broker, cache):
                    self.assertRegex(conf["maxmemory"], r"^\d+(mb|gb)$")
                deployments = by_kind(docs, "Deployment")
                self.assertTrue({"redis-broker", "redis-cache"} <= set(deployments))
                self.assertEqual(by_kind(docs, "PersistentVolumeClaim").keys(), {"redis-broker-data"})

    def test_each_instance_has_its_own_acl_secret_and_service(self):
        for overlay, docs in self.rendered.items():
            deployments, services = by_kind(docs, "Deployment"), by_kind(docs, "Service")
            for name in ("redis-broker", "redis-cache"):
                with self.subTest(overlay=overlay, instance=name):
                    self.assertEqual(redis_conf(docs, name)["aclfile"], "/etc/redis/acl/users.acl")
                    volumes = {v["name"]: v for v in deployments[name]["spec"]["template"]["spec"]["volumes"]}
                    self.assertEqual(volumes["acl"]["secret"]["secretName"], f"{name}-acl")
                    self.assertEqual(services[name]["spec"]["ports"][0]["port"], 6379)
            self.assertNotIn("Secret", {d["kind"] for d in docs}, "no Secret is committed; Vault provisions them")

    def test_redis_image_is_the_ledger_pin(self):
        rows = LEDGER.read_text(encoding="utf-8")
        for overlay, docs in self.rendered.items():
            for name in ("redis-broker", "redis-cache"):
                image = by_kind(docs, "Deployment")[name]["spec"]["template"]["spec"]["containers"][0]["image"]
                with self.subTest(overlay=overlay, instance=name):
                    self.assertRegex(image, r"^redis:\d+\.\d+\.\d+@sha256:[0-9a-f]{64}$")
                    self.assertIn(f"`{image}`", rows)

    def test_data_readiness_gets_only_the_broker_and_the_gateway_only_the_cache(self):
        for overlay, docs in self.rendered.items():
            deployments = by_kind(docs, "Deployment")
            for name in DATA_READINESS_WORKLOADS:
                with self.subTest(overlay=overlay, workload=name):
                    env = env_names(deployments[name])
                    self.assertEqual(env.get("AUTORELIANCE_REDIS_BROKER_VAULT_PATH"), "kv/platform/redis/broker")
                    self.assertNotIn("AUTORELIANCE_REDIS_CACHE_VAULT_PATH", env)
            env = env_names(deployments["api-gateway"])
            self.assertEqual(env.get("AUTORELIANCE_REDIS_CACHE_VAULT_PATH"), "kv/platform/redis/cache")
            self.assertNotIn("AUTORELIANCE_REDIS_BROKER_VAULT_PATH", env)
            others = set(deployments) - set(DATA_READINESS_WORKLOADS) - {"api-gateway"}
            for name in others:
                with self.subTest(overlay=overlay, workload=name):
                    self.assertFalse([k for k in env_names(deployments[name]) if "REDIS" in k])

    def test_no_connection_string_in_rendered_output(self):
        for overlay in OVERLAYS:
            with self.subTest(overlay=overlay):
                text = yaml.safe_dump_all(self.rendered[overlay])
                self.assertNotRegex(text, r"rediss?://")


class OverlayLint(unittest.TestCase):
    def overlay_files(self) -> list[Path]:
        return sorted(p for o in OVERLAYS for p in (K8S / "overlays" / o).rglob("*") if p.is_file())

    def test_overlays_hold_only_a_kustomization_with_resources_and_patches(self):
        files = self.overlay_files()
        self.assertEqual({p.name for p in files}, {"kustomization.yaml"})
        for path in files:
            with self.subTest(overlay=path.parent.name):
                doc = yaml.safe_load(path.read_text(encoding="utf-8"))
                self.assertTrue(set(doc) <= OVERLAY_KEYS, set(doc) - OVERLAY_KEYS)
                self.assertTrue(all(r.startswith("../../base/") for r in doc["resources"]))
                text = path.read_text(encoding="utf-8")
                # A copied manifest has a top-level kind and a pod template; patch targets name a kind but hold neither.
                self.assertNotRegex(text, r"(?m)^kind:\s*(Deployment|Service|NetworkPolicy)\s*$")
                self.assertNotRegex(text, r"(?m)^\s*(template|containers|selector):\s*$")

    def test_patches_change_only_replicas_and_resources_and_never_the_single_replica_workloads(self):
        for path in self.overlay_files():
            doc = yaml.safe_load(path.read_text(encoding="utf-8"))
            for patch in doc.get("patches", []):
                with self.subTest(overlay=path.parent.name, target=patch["target"]["name"]):
                    self.assertNotIn(patch["target"]["name"], SINGLE_REPLICA)
                    for op in yaml.safe_load(patch["patch"]):
                        self.assertEqual(op["op"], "replace")
                        path_ok = op["path"] == "/spec/replicas" or (
                            op["path"].startswith(PATCHABLE[1]) and "/resources/" in op["path"])
                        self.assertTrue(path_ok, op["path"])

    def test_base_has_one_directory_per_deployable(self):
        dirs = {p.name for p in (K8S / "base").iterdir() if p.is_dir()}
        self.assertEqual(dirs, set(DEPLOYABLES) | {"namespaces", "redis-broker", "redis-cache"})
        self.assertIn("networkpolicy-admin-cache.yaml",
                      yaml.safe_load((K8S / "base/data-platform/kustomization.yaml").read_text(encoding="utf-8"))["resources"])


class NoHelm(unittest.TestCase):
    def test_no_helm_chart_exists(self):
        skip = {".git", "node_modules", "target", ".venv"}
        found = [p.relative_to(REPO).as_posix() for name in ("Chart.yaml", "values.yaml")
                 for p in REPO.rglob(name) if not (set(p.relative_to(REPO).parts) & skip)]
        self.assertEqual(found, [], "Helm is Phase 2+ (ADR-007)")


if __name__ == "__main__":
    unittest.main()

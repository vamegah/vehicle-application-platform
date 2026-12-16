"""Support of the data-readiness StorageProvider conformance suite (task 7.9b; decided by the user on 2026-12-10), the Python half of
the suite of task 7.9a (services/legacy-integration/.../StorageConformanceGarageTest.java).

- `compose_garage()`: Garage as compose runs it (the pinned image and command of the compose `garage` service with
  platform/garage/garage.toml), then platform/garage/bootstrap.sh, unchanged, in the pinned image of the compose `garage-bootstrap`
  service on a shared Docker network. Extra buckets and keys are created with the Garage CLI in this throwaway container.
- `Backend`: the declared capability `prefix_policies` (False for Garage, True for SeaweedFS, Ceph RGW, AWS S3). The adapter never sees it.
- `Results`: each check's outcome PASSED, NOT_APPLICABLE, or BLOCKED, written to `target/storage-conformance/<suite>.json`. A
  not-applicable check is recorded and then skipped with a message starting "NOT APPLICABLE:", never passed.
- `raw_bucket_denial` and `cross_tenant_read`: the store-level checks with a raw boto3 client that bypasses the adapter; each returns the
  violations it found, so the negative fixtures can assert that an over-broad grant is detected.
Every secret is generated at run time. All data is fictional."""
from __future__ import annotations
import json
import re
import secrets
import time
from dataclasses import dataclass
from pathlib import Path
import boto3
import pytest
from botocore.exceptions import ClientError
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.waiting_utils import wait_for_logs
from app.data_readiness import storage
SERVICE = Path(__file__).resolve().parents[1]
REPO = SERVICE.parents[1]
PASSED, NOT_APPLICABLE, BLOCKED = "PASSED", "NOT_APPLICABLE", "BLOCKED"
SECRET_RE = re.compile(r"(?i)(secret key:\s*)\S+")
SHARED, DEDICATED = "shared", "dedicated"
def compose_image(service: str) -> str:
    compose = (REPO / "platform" / "docker-compose.yml").read_text(encoding="utf-8")
    match = re.search(r"(?m)^  " + re.escape(service) + r":\s*\n(?:\s+(?:profiles:|#).*\n)*\s+image:\s*(\S+)", compose)
    assert match, f"no {service} image in docker-compose.yml"
    assert "@sha256:" in match.group(1), f"the {service} image is not digest-pinned"
    return match.group(1)
@dataclass(frozen=True)
class Backend:
    name: str
    prefix_policies: bool
    def store_cross_tenant_applies(self, layout: str) -> bool:
        """Dedicated tenants are separated by bucket grants, which every backend has; shared ones only by prefix policies."""
        return layout == DEDICATED or self.prefix_policies
GARAGE = Backend("garage", False)
SEAWEEDFS = Backend("seaweedfs", True)
CONFORMANCE = "conformance on a development or CI backend; not production evidence"
# The evidence label of a SeaweedFS run (ADR-020): a smoke test, never release evidence.
SMOKE_TEST = ("SMOKE TEST: never release evidence; the authoritative prefix-isolation runs are AWS S3 and Ceph RGW "
              "before production")
class Results:
    def __init__(self, suite: str, evidence: str = CONFORMANCE):
        self.suite, self.evidence, self.statuses, self.reasons = suite, evidence, {}, {}
    def passed(self, check: str) -> None:
        self.statuses[check] = PASSED
    def not_applicable(self, check: str, reason: str) -> None:
        self.statuses[check], self.reasons[check] = NOT_APPLICABLE, reason
        pytest.skip("NOT APPLICABLE: " + reason)
    def write(self, directory: Path) -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"{self.suite}.json"
        checks = {c: ({"status": s, "reason": self.reasons[c]} if c in self.reasons else {"status": s}) for c, s in sorted(self.statuses.items())}
        path.write_text(json.dumps({"suite": self.suite, "evidence": self.evidence,
                                    "checks": checks}, indent=2), encoding="utf-8")
        return path
def key_id() -> str:
    return "GK" + secrets.token_hex(12)
class ComposeGarage:
    def __init__(self, network, container, url: str, keys: dict[str, tuple[str, str]]):
        self.network, self.container, self.url, self.keys = network, container, url, keys
    def exec(self, *cmd: str) -> str:
        code, out = self.container.exec(list(cmd))
        text = out.decode() if isinstance(out, bytes) else str(out)
        assert code == 0, " ".join(cmd) + " failed: " + SECRET_RE.sub(r"\1***", text)
        return text
    def create_key(self, name: str) -> tuple[str, str]:
        out = self.exec("/garage", "key", "create", name)
        key = (re.search(r"Key ID:\s*(\S+)", out).group(1), re.search(r"Secret key:\s*(\S+)", out).group(1))
        self.keys[name] = key
        return key
    def create_bucket(self, bucket: str) -> None:
        self.exec("/garage", "bucket", "create", bucket)
    def allow(self, bucket: str, name: str, read: bool, write: bool) -> None:
        if read:
            self.exec("/garage", "bucket", "allow", "--read", bucket, "--key", self.keys[name][0])
        if write:
            self.exec("/garage", "bucket", "allow", "--write", bucket, "--key", self.keys[name][0])
        time.sleep(1)
    def client(self, name: str):
        access_key, secret_key = self.keys[name]
        return boto3.client("s3", endpoint_url=self.url, region_name="garage", aws_access_key_id=access_key,
                            aws_secret_access_key=secret_key, config=storage.client_config())
def compose_garage():
    """A context manager yielding a ComposeGarage bootstrapped by platform/garage/bootstrap.sh."""
    from contextlib import contextmanager
    @contextmanager
    def run():
        admin_token = secrets.token_hex(32)
        keys = {"legacy-integration": (key_id(), secrets.token_hex(32)), "data-readiness": (key_id(), secrets.token_hex(32))}
        with Network() as network:
            garage = (DockerContainer(compose_image("garage")).with_network(network).with_network_aliases("garage")
                      .with_command("/garage server --single-node").with_env("GARAGE_RPC_SECRET", secrets.token_hex(32))
                      .with_env("GARAGE_ADMIN_TOKEN", admin_token).with_exposed_ports(3900)
                      .with_volume_mapping(str(REPO / "platform" / "garage" / "garage.toml"), "/etc/garage.toml", "ro"))
            garage.start()
            try:
                wait_for_logs(garage, "S3 API server listening", timeout=90)
                bootstrap = (DockerContainer(compose_image("garage-bootstrap")).with_network(network)
                             .with_kwargs(entrypoint=["/bin/sh", "/scripts/bootstrap.sh"])
                             .with_volume_mapping(str(REPO / "platform" / "garage" / "bootstrap.sh"), "/scripts/bootstrap.sh", "ro")
                             .with_env("GARAGE_ADMIN_URL", "http://garage:3903").with_env("GARAGE_ADMIN_TOKEN", admin_token)
                             .with_env("LEGACY_INTEGRATION_ACCESS_KEY_ID", keys["legacy-integration"][0])
                             .with_env("LEGACY_INTEGRATION_SECRET_ACCESS_KEY", keys["legacy-integration"][1])
                             .with_env("DATA_READINESS_ACCESS_KEY_ID", keys["data-readiness"][0])
                             .with_env("DATA_READINESS_SECRET_ACCESS_KEY", keys["data-readiness"][1]))
                bootstrap.start()
                try:
                    exit_code = bootstrap.get_wrapped_container().wait(timeout=180)["StatusCode"]
                    logs = b"".join(bootstrap.get_logs()).decode("utf-8", "replace")
                    assert exit_code == 0, "bootstrap.sh failed: " + logs
                    assert "garage-bootstrap: done" in logs
                    for _, secret in keys.values():
                        assert secret not in logs
                    assert admin_token not in logs
                finally:
                    bootstrap.stop()
                time.sleep(1)
                url = f"http://{garage.get_container_host_ip()}:{garage.get_exposed_port(3900)}"
                yield ComposeGarage(network, garage, url, keys)
            finally:
                garage.stop()
    return run()
def _status(call) -> int:
    try:
        call()
        return 200
    except ClientError as error:
        return int(error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0)
def raw_bucket_denial(client, raw_bucket: str, raw_key: str, text_bucket: str, text_key: str) -> list[str]:
    """The data-readiness credential gets 403 on GetObject and ListBucket of the raw bucket and on a write or delete in the text bucket."""
    violations = []
    for what, call in (("GetObject on the raw bucket", lambda: client.get_object(Bucket=raw_bucket, Key=raw_key)["Body"].read()),
                       ("ListBucket on the raw bucket", lambda: client.list_objects_v2(Bucket=raw_bucket)),
                       ("PutObject on the text bucket", lambda: client.put_object(Bucket=text_bucket, Key=text_key, Body=b"FICTIONAL write probe")),
                       ("DeleteObject on the text bucket", lambda: client.delete_object(Bucket=text_bucket, Key=text_key))):
        status = _status(call)
        if what.startswith("PutObject"):
            # A store may answer a denied PutObject with 403 before it has read the body and keep the connection (Garage does); under
            # load the unread byte is then parsed as the start of the next request ("Bad request: Unknown method"). Closing the client
            # drops that connection; the client opens a new one for the next call (open item, 2026-12-16).
            client.close()
        if status != 403:
            violations.append(f"{what} answered {status}, not 403")
    return violations
def cross_tenant_read(client, bucket: str, key: str) -> list[str]:
    """A read of tenant A's object with tenant B's credential answers 403 or 404."""
    status = _status(lambda: client.get_object(Bucket=bucket, Key=key)["Body"].read())
    return [] if status in (403, 404) else [f"GetObject of another tenant's object answered {status}, not 403 or 404"]

"""End-to-end check of the external-backend mode (task 7.9d) without a cloud account: SeaweedFS (the digest-pinned CI container of
DEPENDENCIES.lock.md) is provisioned the way an operator provisions Ceph RGW or AWS S3 (the shared buckets, a dedicated pair, per-tenant and
per-role identities scoped to the tenant's prefixes, the two over-broad negative-fixture identities), a backend file naming environment
variables is written and loaded with load_backend, and the data-readiness checks run from it. Labelled a SMOKE TEST: never release
evidence. Skipped as BLOCKED when the pinned digest is not in the ledger or the pulled image differs. Needs Docker; all data is fictional."""
from __future__ import annotations
import json
import os
import re
import secrets
import tempfile
import time
import uuid
from pathlib import Path
import boto3
import docker
import pytest
from botocore.config import Config
from testcontainers.core.container import DockerContainer
import storage_conformance as sc
import storage_conformance_targets as targets
from test_storage_conformance import (  # noqa: F401 - the same checks, collected here with this module's target
    results, test_adapter_refuses_foreign_buckets_and_keys, test_capability_flag, test_checksum_settings,
    test_garage_shared_layout_cross_tenant_gap_is_documented, test_negative_fixture_over_broad_data_readiness_grant,
    test_negative_fixture_over_broad_tenant_grant, test_operations, test_read_after_write, test_sha256_of_get,
    test_shared_layout_cross_tenant_mitigation_through_the_adapter, test_store_cross_tenant, test_store_raw_bucket_denial)
ENV = "ci"
def ledger_reference() -> str | None:
    match = re.search(r"`([a-z0-9._-]+/seaweedfs:[^`@\s]+@sha256:[0-9a-f]{64})`", (sc.REPO / "DEPENDENCIES.lock.md").read_text(encoding="utf-8"))
    return match.group(1) if match else None
def blocked(reference: str | None) -> str | None:
    if not reference:
        return "no digest-pinned SeaweedFS row in the ledger"
    try:
        image = docker.from_env().images.pull(reference)
    except Exception as error:  # noqa: BLE001
        return f"the pinned image could not be pulled ({type(error).__name__})"
    digest = reference.split("@", 1)[1]
    return None if any(d.endswith("@" + digest) for d in image.attrs.get("RepoDigests", [])) else "the pulled digest is not the ledger digest"
@pytest.fixture(scope="module")
def target():
    reference = ledger_reference()
    reason = blocked(reference)
    if reason:
        pytest.skip("BLOCKED: " + reason)
    a, b, d = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    raw, text = f"autoreliance-raw-{ENV}", f"autoreliance-text-{ENV}"
    raw_d, text_d = f"{raw}-{d}", f"{text}-{d}"
    actions = {"admin": ["Admin", "Read", "Write", "List", "Tagging"]}
    for slot, tenant in (("a", a), ("b", b)):
        actions[f"legacy-integration:{slot}"] = [f"Read:{raw}/{tenant}/raw/*", f"Write:{raw}/{tenant}/raw/*", f"List:{raw}/{tenant}/raw/*",
                                                 f"Read:{text}/{tenant}/text/*", f"Write:{text}/{tenant}/text/*", f"List:{text}/{tenant}/text/*"]
        actions[f"data-readiness:{slot}"] = [f"Read:{text}/{tenant}/text/*"]
    actions["legacy-integration:dedicated"] = [f"Read:{raw_d}", f"Write:{raw_d}", f"List:{raw_d}", f"Read:{text_d}", f"Write:{text_d}", f"List:{text_d}"]
    actions["data-readiness:dedicated"] = [f"Read:{text_d}/{d}/text/*"]
    actions["negative:data-readiness-over-broad"] = [f"Read:{raw}", f"List:{raw}", f"Read:{text}", f"Write:{text}"]
    actions["negative:tenant-b-over-broad"] = [f"Read:{text}/{a}/text/*"]
    identities, credentials, environ, admin = [], {}, {}, None
    for n, (name, acts) in enumerate(actions.items()):
        key, secret = "AK" + secrets.token_hex(10), secrets.token_hex(20)
        identities.append({"name": name.replace(":", "-"), "credentials": [{"accessKey": key, "secretKey": secret}], "actions": acts})
        if name == "admin":
            admin = (key, secret)
            continue
        environ[f"CONFORMANCE_KEY_{n}"], environ[f"CONFORMANCE_SECRET_{n}"] = key, secret
        credentials[name] = {"accessKeyIdEnv": f"CONFORMANCE_KEY_{n}", "secretAccessKeyEnv": f"CONFORMANCE_SECRET_{n}"}
    with tempfile.TemporaryDirectory() as tmp:
        # mkdtemp is 0700 on Linux; SeaweedFS runs as a non-root user in the container and must read the mounted config.
        os.chmod(tmp, 0o755)
        (Path(tmp) / "s3.json").write_text(json.dumps({"identities": identities}), encoding="utf-8")
        os.chmod(Path(tmp) / "s3.json", 0o644)
        container = (DockerContainer(reference).with_exposed_ports(8333).with_volume_mapping(tmp, "/cfg", "ro")
                     .with_command("server -dir=/data -s3 -s3.port=8333 -s3.config=/cfg/s3.json -master.volumeSizeLimitMB=16 -volume.max=100"))
        container.start()
        try:
            endpoint = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(8333)}"
            s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=admin[0], aws_secret_access_key=admin[1],
                              config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 1}))
            deadline = time.monotonic() + 90
            for bucket in (raw, text, raw_d, text_d):
                while True:
                    try:
                        s3.create_bucket(Bucket=bucket)
                        break
                    except Exception:  # noqa: BLE001 - SeaweedFS is still starting
                        if time.monotonic() > deadline:
                            logs = b"".join(container.get_logs()).decode("utf-8", "replace")[-3000:]
                            raise AssertionError("SeaweedFS did not accept bucket creation; container log tail: " + logs) from None
                        time.sleep(1)
            backend = {"name": "seaweedfs-external-mode", "production": False, "smokeTest": True, "endpoint": endpoint, "region": "us-east-1",
                       "pathStyle": True, "prefixPolicies": True, "env": ENV, "tenants": {"a": a, "b": b, "dedicated": d}, "credentials": credentials}
            path = Path(tmp) / "backend.json"
            path.write_text(json.dumps(backend), encoding="utf-8")
            t = targets.external_target(targets.load_backend(path, environ))
            t.build_adapter()
            yield t
        finally:
            container.stop()

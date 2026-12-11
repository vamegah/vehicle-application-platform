"""The StorageProvider conformance checks of the read-only data-readiness adapter (task 7.9b; the backend source refactored out in 7.9d).
This module runs them against Garage, started as compose runs it and bootstrapped by platform/garage/bootstrap.sh unchanged;
test_storage_conformance_external.py runs the same checks against an external backend from a file, and
test_storage_conformance_external_seaweed.py runs them through that file mode against a SeaweedFS container.

Every check runs under the shared and the dedicated layout with the same `StorageProvider`; only the backend settings, the layout entry,
and the credential differ. The adapter is read-only on the text bucket, so its operations are `get_object` and `head_object`; the test
objects are written with the tenant's legacy-integration credential. Store-level checks use a raw boto3 client that bypasses the adapter.
Every outcome goes to target/storage-conformance/<suite>.json and is asserted when the module ends; the expected outcomes follow the
backend's declared prefix policies: on Garage under the shared layout the store-level cross-tenant check is NOT_APPLICABLE (never passed)
and the gap test runs in its place; on a prefix-capable backend the cross-tenant check must be PASSED. Needs Docker; all data is fictional."""
from __future__ import annotations
import hashlib
import uuid
import pytest
import storage_conformance as sc
import storage_conformance_targets as targets
from app.data_readiness import storage
from app.data_readiness.storage import KeyNotTenants, ObjectMissing, StorageRefused
pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")
LAYOUTS = (sc.SHARED, sc.DEDICATED)
CHECKS = ("operations", "sha256_of_get", "checksum_settings", "read_after_write", "adapter_refuses_foreign_buckets_and_keys",
          "store_raw_bucket_denial")
@pytest.fixture(scope="module")
def target():
    with sc.compose_garage() as garage:
        t = targets.garage_target(garage)
        t.build_adapter()
        yield t
def expected(backend: sc.Backend) -> dict:
    out = {}
    for layout in LAYOUTS:
        for check in CHECKS:
            out[f"{check}[{layout}]"] = sc.PASSED
        out[f"store_cross_tenant[{layout}]"] = sc.PASSED if backend.store_cross_tenant_applies(layout) else sc.NOT_APPLICABLE
    out["garage_shared_layout_cross_tenant_gap_is_documented"] = sc.NOT_APPLICABLE if backend.prefix_policies else sc.PASSED
    for check in ("shared_layout_cross_tenant_mitigation_through_the_adapter", "negative_fixture_over_broad_data_readiness_grant",
                  "negative_fixture_over_broad_tenant_grant", "capability_flag"):
        out[check] = sc.PASSED
    return out
@pytest.fixture(scope="module")
def results(target):
    r = sc.Results(target.suite, target.evidence)
    yield r
    leftovers = target.remove_written() if target.clean_up else []
    path = r.write(sc.SERVICE / "target" / "storage-conformance")
    assert r.statuses == expected(target.backend), f"every check's outcome ({path})"
    assert leftovers == [], f"every object the suite wrote is deleted: {leftovers}"
def put_text(target, tenant: str, bucket: str) -> tuple[str, bytes, str]:
    """A text object of `tenant` in `bucket`, written with the tenant's legacy-integration credential; returns (uri, bytes, sha256)."""
    data = f"FICTIONAL text of {tenant} {uuid.uuid4()}".encode()
    sha = hashlib.sha256(data).hexdigest()
    key = f"{tenant}/text/documents/{uuid.uuid4()}/{sha}.txt"
    target.put(tenant, bucket, key, data)
    return f"s3://{bucket}/{key}", data, sha
def own(target, s) -> tuple[str, bytes, str]:
    return put_text(target, s.a, s.text_bucket)
def other_tenants(target, s) -> tuple[str, bytes, str]:
    return put_text(target, s.b, f"autoreliance-text-{target.env}")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_operations(target, results, layout):
    s = target.scenarios[layout]
    uri, data, _ = own(target, s)
    assert uri.startswith(f"s3://{s.text_bucket}/{s.a}/text/")
    assert target.adapter.get_object(s.a, uri, 1 << 20) == data
    assert target.adapter.head_object(s.a, uri) == len(data)
    with pytest.raises(ObjectMissing):
        target.adapter.get_object(s.a, f"s3://{s.text_bucket}/{s.a}/text/documents/{uuid.uuid4()}/{'0' * 64}.txt", 1024)
    results.passed(f"operations[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_sha256_of_get(target, results, layout):
    s = target.scenarios[layout]
    uri, data, sha = own(target, s)
    body = target.adapter.get_object(s.a, uri, len(data))
    # The adapter returns the stored bytes; the document consumer compares their SHA-256 with textSha256 (the key's hash) and drops a
    # mismatch. An oversize body is detectable: at most max_bytes + 1 bytes are read.
    assert hashlib.sha256(body).hexdigest() == sha == uri.rsplit("/", 1)[1][:64]
    assert len(target.adapter.get_object(s.a, uri, len(data) - 1)) == len(data)
    results.passed(f"sha256_of_get[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_checksum_settings(target, results, layout):
    s = target.scenarios[layout]
    config = storage.client_config(True)
    assert (config.request_checksum_calculation, config.response_checksum_validation) == ("when_required", "when_required")
    uri, _, _ = own(target, s)
    target.sent.clear()
    target.adapter.get_object(s.a, uri, 1 << 20)
    target.adapter.head_object(s.a, uri)
    assert [r.method for r in target.sent] == ["GET", "HEAD"]
    for request in target.sent:
        headers = {k.lower() for k in request.headers.keys()}
        assert not any(h.startswith("x-amz-checksum") for h in headers), headers
        if target.settings.path_style:
            assert f"/{s.text_bucket}/" in request.url, "path-style addressing"
    results.passed(f"checksum_settings[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_read_after_write(target, results, layout):
    s = target.scenarios[layout]
    for _ in range(5):
        uri, data, _ = own(target, s)
        assert target.adapter.head_object(s.a, uri) == len(data)
        assert target.adapter.get_object(s.a, uri, 1 << 20) == data
    results.passed(f"read_after_write[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_adapter_refuses_foreign_buckets_and_keys(target, results, layout):
    s = target.scenarios[layout]
    of_b, _, _ = other_tenants(target, s)
    sha = "ab" * 32
    foreign = [of_b,
               f"s3://{s.raw_bucket}/{s.a}/raw/documents/{uuid.uuid4()}/{sha}.pdf",
               f"s3://{s.text_bucket}-x/{s.a}/text/documents/x/{sha}.txt",
               f"s3://{s.text_bucket}/{s.b}/text/documents/x/{sha}.txt",
               f"s3://{s.text_bucket}/{s.a}/text/documents/../../{s.b}/text/documents/x.txt",
               f"s3://{s.text_bucket}/{s.a}/raw/documents/x/{sha}.pdf",
               "not-a-uri"]
    target.sent.clear()
    for uri in foreign:
        with pytest.raises(StorageRefused):
            target.adapter.get_object(s.a, uri, 1024)
        with pytest.raises(StorageRefused):
            target.adapter.head_object(s.a, uri)
    with pytest.raises(StorageRefused):
        target.adapter.get_object(str(uuid.uuid4()), of_b, 1024)
    assert target.sent == [], "no request for a refused location"
    results.passed(f"adapter_refuses_foreign_buckets_and_keys[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_store_cross_tenant(target, results, layout):
    check = f"store_cross_tenant[{layout}]"
    if not target.backend.store_cross_tenant_applies(layout):
        results.not_applicable(check, f"{target.backend.name} has no prefix policies, so tenants in a shared bucket are separated only by the "
                                      "adapter check (dev limitation, ADR-020); the gap test and the mitigation test run instead")
    s = target.scenarios[layout]
    uri, _, _ = own(target, s)
    bucket, key = uri[5:].split("/", 1)
    # Tenant B's data-readiness credential against tenant A's text object.
    assert sc.cross_tenant_read(target.client(target.other_tenant_reader), bucket, key) == []
    results.passed(check)
@pytest.mark.parametrize("layout", LAYOUTS)
def test_store_raw_bucket_denial(target, results, layout):
    s = target.scenarios[layout]
    raw_key = f"{s.a}/raw/documents/{uuid.uuid4()}/{'cd' * 32}.pdf"
    target.put(s.a, s.raw_bucket, raw_key, b"%PDF-1.7 FICTIONAL")
    reader = target.client(target.reader_name(s.a))
    probe = f"{s.a}/text/documents/probe-{uuid.uuid4()}.txt"
    assert sc.raw_bucket_denial(reader, s.raw_bucket, raw_key, s.text_bucket, probe) == []
    results.passed(f"store_raw_bucket_denial[{layout}]")
def test_garage_shared_layout_cross_tenant_gap_is_documented(target, results):
    check = "garage_shared_layout_cross_tenant_gap_is_documented"
    if target.backend.prefix_policies:
        results.not_applicable(check, f"{target.backend.name} has prefix policies, so the store-level cross-tenant check runs instead")
    s = target.scenarios[sc.SHARED]
    uri, data, _ = own(target, s)
    bucket, key = uri[5:].split("/", 1)
    # A raw S3 client with tenant B's dev credential, bypassing the adapter, reads tenant A's object in the shared text bucket and
    # SUCCEEDS: Garage cannot scope a key to a prefix (ADR-020). If this read ever fails, Garage gained prefix scoping: revisit the dev
    # limitation and the prefix_policies flag of GARAGE. The suite fails loudly here rather than silently passing.
    b = target.client(target.other_tenant_reader)
    assert sc.cross_tenant_read(b, bucket, key) != [], "the documented Garage gap"
    assert b.get_object(Bucket=bucket, Key=key)["Body"].read() == data
    results.passed(check)
def test_shared_layout_cross_tenant_mitigation_through_the_adapter(target, results):
    s = target.scenarios[sc.SHARED]
    uri, _, _ = own(target, s)
    target.sent.clear()
    with pytest.raises(KeyNotTenants):
        target.adapter.get_object(s.b, uri, 1024)
    with pytest.raises(KeyNotTenants):
        target.adapter.head_object(s.b, uri)
    assert target.sent == [], "the adapter refuses before any request"
    results.passed("shared_layout_cross_tenant_mitigation_through_the_adapter")
def test_negative_fixture_over_broad_data_readiness_grant(target, results):
    s = target.scenarios[sc.SHARED]
    raw_key = f"{s.a}/raw/documents/{uuid.uuid4()}/{'ef' * 32}.pdf"
    target.put(s.a, s.raw_bucket, raw_key, b"%PDF-1.7 FICTIONAL")
    probe = f"{s.a}/text/documents/over-broad-probe-{uuid.uuid4()}.txt"
    violations = sc.raw_bucket_denial(target.client(target.over_broad_data_readiness()), s.raw_bucket, raw_key, s.text_bucket, probe)
    # Each over-granted operation is reported.
    for what in ("GetObject on the raw bucket", "ListBucket on the raw bucket", "PutObject on the text bucket", "DeleteObject on the text bucket"):
        assert any(v.startswith(what) for v in violations), (what, violations)
    results.passed("negative_fixture_over_broad_data_readiness_grant")
def test_negative_fixture_over_broad_tenant_grant(target, results):
    layout, name = target.over_broad_tenant()
    s = target.scenarios[layout]
    uri, _, _ = own(target, s)
    bucket, key = uri[5:].split("/", 1)
    assert sc.cross_tenant_read(target.client(name), bucket, key) != [], "a tenant key granted tenant A's objects must fail the cross-tenant check"
    results.passed("negative_fixture_over_broad_tenant_grant")
def test_capability_flag(target, results):
    assert target.backend.store_cross_tenant_applies(sc.DEDICATED) is True
    assert target.backend.store_cross_tenant_applies(sc.SHARED) is target.backend.prefix_policies, "not applicable exactly without prefix policies"
    assert sc.GARAGE.prefix_policies is False and sc.SEAWEEDFS.prefix_policies is True
    results.passed("capability_flag")

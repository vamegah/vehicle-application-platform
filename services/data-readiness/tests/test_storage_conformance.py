"""The StorageProvider conformance suite for the read-only data-readiness adapter against Garage (task 7.9b; decided by the user on
2026-12-10). Garage runs as compose runs it and platform/garage/bootstrap.sh creates the buckets and keys, unchanged. Every check runs
under the shared and the dedicated layout with the same `StorageProvider`; only the layout entry and the credential differ. The adapter is
read-only on the text bucket, so its operations are `get_object` and `head_object`; the test objects are written with the
legacy-integration key, as legacy-integration writes them. Store-level checks use a raw boto3 client that bypasses the adapter. Every
outcome goes to target/storage-conformance/python-garage.json and is asserted when the module ends: on Garage under the shared layout the
store-level cross-tenant check is NOT_APPLICABLE (never passed), and the gap test and the mitigation test run in its place. Needs Docker;
all data is fictional."""
from __future__ import annotations
import hashlib
import uuid
import boto3
import pytest
import storage_conformance as sc
from app.data_readiness import storage
from app.data_readiness.storage import KeyNotTenants, LayoutResolver, ObjectMissing, StorageProvider, StorageRefused, StorageSettings
pytestmark = pytest.mark.filterwarnings("ignore::DeprecationWarning")
BACKEND = sc.GARAGE
ENV = "dev"
LAYOUTS = (sc.SHARED, sc.DEDICATED)
RESULTS = sc.Results("python-garage")
class Scenario:
    def __init__(self, layout, a, b, raw_bucket, text_bucket, keys, adapter, sent):
        self.layout, self.a, self.b, self.raw_bucket, self.text_bucket = layout, a, b, raw_bucket, text_bucket
        self.keys, self.adapter, self.sent = keys, adapter, sent
def _adapter(garage, tenants, dedicated, keys, sent) -> StorageProvider:
    entries = {dedicated: {"storage.layout": "dedicated", "storage.layout.reason": "physical-isolation",
                           "storage.layout.approval-ref": "DEC-FICTIONAL-60"}} if dedicated else {}
    layouts = LayoutResolver(ENV, tenants, lambda t: (entries.get(t), 1 if t in entries else None))
    def factory(*args, **kwargs):
        client = boto3.client(*args, **kwargs)
        client.meta.events.register("before-send.s3.*", lambda request, **_: sent.append(request))
        return client
    return StorageProvider(layouts, StorageSettings(garage.url, "garage", True), lambda t: garage.keys[keys.get(t, "data-readiness")],
                           client_factory=factory, process_id="data-readiness/storage-adapter")
@pytest.fixture(scope="module")
def garage():
    with sc.compose_garage() as g:
        yield g
@pytest.fixture(scope="module")
def scenarios(garage):
    out = {}
    sent_shared: list = []
    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    out[sc.SHARED] = Scenario(sc.SHARED, a, b, f"autoreliance-raw-{ENV}", f"autoreliance-text-{ENV}", {},
                              _adapter(garage, [a, b], None, {}, sent_shared), sent_shared)
    # Dedicated: the exception tenant's own bucket pair, its own legacy-integration-side writer key, and its own read-only
    # data-readiness key on its text bucket only (as storage-provision grants); the other tenant keeps the dev data-readiness key.
    d, other = str(uuid.uuid4()), str(uuid.uuid4())
    raw, text = f"autoreliance-raw-{ENV}-{d}", f"autoreliance-text-{ENV}-{d}"
    garage.create_bucket(raw)
    garage.create_bucket(text)
    garage.create_key("writer-dedicated")
    garage.allow(raw, "writer-dedicated", True, True)
    garage.allow(text, "writer-dedicated", True, True)
    garage.create_key("data-readiness-dedicated")
    garage.allow(text, "data-readiness-dedicated", True, False)
    sent_dedicated: list = []
    out[sc.DEDICATED] = Scenario(sc.DEDICATED, d, other, raw, text, {d: "data-readiness-dedicated"},
                                 _adapter(garage, [d, other], d, {d: "data-readiness-dedicated"}, sent_dedicated), sent_dedicated)
    yield out
@pytest.fixture(scope="module", autouse=True)
def expected_outcomes():
    yield
    path = RESULTS.write(sc.SERVICE / "target" / "storage-conformance")
    expected = {}
    for layout in LAYOUTS:
        for check in ("operations", "sha256_of_get", "checksum_settings", "read_after_write", "adapter_refuses_foreign_buckets_and_keys",
                      "store_raw_bucket_denial"):
            expected[f"{check}[{layout}]"] = sc.PASSED
        expected[f"store_cross_tenant[{layout}]"] = sc.PASSED if BACKEND.store_cross_tenant_applies(layout) else sc.NOT_APPLICABLE
    for check in ("garage_shared_layout_cross_tenant_gap_is_documented", "shared_layout_cross_tenant_mitigation_through_the_adapter",
                  "negative_fixture_over_broad_data_readiness_grant", "negative_fixture_over_broad_tenant_grant", "capability_flag"):
        expected[check] = sc.PASSED
    assert RESULTS.statuses == expected, f"every check's outcome ({path})"
def writer(garage, s: Scenario):
    return garage.client("writer-dedicated" if s.layout == sc.DEDICATED else "legacy-integration")
def put_text(garage, s: Scenario, tenant: str) -> tuple[str, bytes, str]:
    """A text object of `tenant` written as legacy-integration writes it; returns (uri, bytes, sha256)."""
    data = f"FICTIONAL text of {tenant} {uuid.uuid4()}".encode()
    sha = hashlib.sha256(data).hexdigest()
    bucket = s.text_bucket if tenant == s.a else f"autoreliance-text-{ENV}"
    key = f"{tenant}/text/documents/{uuid.uuid4()}/{sha}.txt"
    (writer(garage, s) if tenant == s.a else garage.client("legacy-integration")).put_object(Bucket=bucket, Key=key, Body=data)
    return f"s3://{bucket}/{key}", data, sha
@pytest.mark.parametrize("layout", LAYOUTS)
def test_operations(garage, scenarios, layout):
    s = scenarios[layout]
    uri, data, _ = put_text(garage, s, s.a)
    assert uri.startswith(f"s3://{s.text_bucket}/{s.a}/text/")
    assert s.adapter.get_object(s.a, uri, 1 << 20) == data
    assert s.adapter.head_object(s.a, uri) == len(data)
    with pytest.raises(ObjectMissing):
        s.adapter.get_object(s.a, f"s3://{s.text_bucket}/{s.a}/text/documents/{uuid.uuid4()}/{'0' * 64}.txt", 1024)
    RESULTS.passed(f"operations[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_sha256_of_get(garage, scenarios, layout):
    s = scenarios[layout]
    uri, data, sha = put_text(garage, s, s.a)
    body = s.adapter.get_object(s.a, uri, len(data))
    # The adapter returns the stored bytes; the document consumer compares their SHA-256 with textSha256 (the key's hash) and drops a
    # mismatch. An oversize body is detectable: at most max_bytes + 1 bytes are read.
    assert hashlib.sha256(body).hexdigest() == sha == uri.rsplit("/", 1)[1][:64]
    assert len(s.adapter.get_object(s.a, uri, len(data) - 1)) == len(data)
    RESULTS.passed(f"sha256_of_get[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_checksum_settings(garage, scenarios, layout):
    s = scenarios[layout]
    config = storage.client_config(True)
    assert (config.request_checksum_calculation, config.response_checksum_validation) == ("when_required", "when_required")
    uri, _, _ = put_text(garage, s, s.a)
    s.sent.clear()
    s.adapter.get_object(s.a, uri, 1 << 20)
    s.adapter.head_object(s.a, uri)
    assert [r.method for r in s.sent] == ["GET", "HEAD"]
    for request in s.sent:
        headers = {k.lower() for k in request.headers.keys()}
        assert not any(h.startswith("x-amz-checksum") for h in headers), headers
        assert f"/{s.text_bucket}/" in request.url, "path-style addressing"
    RESULTS.passed(f"checksum_settings[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_read_after_write(garage, scenarios, layout):
    s = scenarios[layout]
    for _ in range(5):
        uri, data, _ = put_text(garage, s, s.a)
        assert s.adapter.head_object(s.a, uri) == len(data)
        assert s.adapter.get_object(s.a, uri, 1 << 20) == data
    RESULTS.passed(f"read_after_write[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_adapter_refuses_foreign_buckets_and_keys(garage, scenarios, layout):
    s = scenarios[layout]
    of_b, _, _ = put_text(garage, s, s.b)
    sha = "ab" * 32
    foreign = [of_b,
               f"s3://{s.raw_bucket}/{s.a}/raw/documents/{uuid.uuid4()}/{sha}.pdf",
               f"s3://{s.text_bucket}-x/{s.a}/text/documents/x/{sha}.txt",
               f"s3://{s.text_bucket}/{s.b}/text/documents/x/{sha}.txt",
               f"s3://{s.text_bucket}/{s.a}/text/documents/../../{s.b}/text/documents/x.txt",
               f"s3://{s.text_bucket}/{s.a}/raw/documents/x/{sha}.pdf",
               "not-a-uri"]
    s.sent.clear()
    for uri in foreign:
        with pytest.raises(StorageRefused):
            s.adapter.get_object(s.a, uri, 1024)
        with pytest.raises(StorageRefused):
            s.adapter.head_object(s.a, uri)
    with pytest.raises(StorageRefused):
        s.adapter.get_object(str(uuid.uuid4()), of_b, 1024)
    assert s.sent == [], "no request for a refused location"
    RESULTS.passed(f"adapter_refuses_foreign_buckets_and_keys[{layout}]")
@pytest.mark.parametrize("layout", LAYOUTS)
def test_store_cross_tenant(garage, scenarios, layout):
    check = f"store_cross_tenant[{layout}]"
    if not BACKEND.store_cross_tenant_applies(layout):
        RESULTS.not_applicable(check, f"{BACKEND.name} has no prefix policies, so tenants in a shared bucket are separated only by the adapter "
                                      "check (dev limitation, ADR-020); the gap test and the mitigation test run instead")
    s = scenarios[layout]
    uri, _, _ = put_text(garage, s, s.a)
    bucket, key = uri[5:].split("/", 1)
    # Tenant B's credential (the dev data-readiness key) against tenant A's object in A's dedicated text bucket.
    assert sc.cross_tenant_read(garage.client("data-readiness"), bucket, key) == []
    RESULTS.passed(check)
@pytest.mark.parametrize("layout", LAYOUTS)
def test_store_raw_bucket_denial(garage, scenarios, layout):
    s = scenarios[layout]
    raw_key = f"{s.a}/raw/documents/{uuid.uuid4()}/{'cd' * 32}.pdf"
    writer(garage, s).put_object(Bucket=s.raw_bucket, Key=raw_key, Body=b"%PDF-1.7 FICTIONAL")
    dr = garage.client(s.keys.get(s.a, "data-readiness"))
    assert sc.raw_bucket_denial(dr, s.raw_bucket, raw_key, s.text_bucket, f"{s.a}/text/documents/probe.txt") == []
    RESULTS.passed(f"store_raw_bucket_denial[{layout}]")
def test_garage_shared_layout_cross_tenant_gap_is_documented(garage, scenarios):
    s = scenarios[sc.SHARED]
    uri, data, _ = put_text(garage, s, s.a)
    bucket, key = uri[5:].split("/", 1)
    # A raw S3 client with tenant B's dev credential, bypassing the adapter, reads tenant A's object in the shared text bucket and
    # SUCCEEDS: Garage cannot scope a key to a prefix (ADR-020). If this read ever fails, Garage gained prefix scoping: revisit the dev
    # limitation and the prefix_policies flag of GARAGE. The suite fails loudly here rather than silently passing.
    b = garage.client("data-readiness")
    assert sc.cross_tenant_read(b, bucket, key) != [], "the documented Garage gap"
    assert b.get_object(Bucket=bucket, Key=key)["Body"].read() == data
    RESULTS.passed("garage_shared_layout_cross_tenant_gap_is_documented")
def test_shared_layout_cross_tenant_mitigation_through_the_adapter(garage, scenarios):
    s = scenarios[sc.SHARED]
    uri, _, _ = put_text(garage, s, s.a)
    s.sent.clear()
    with pytest.raises(KeyNotTenants):
        s.adapter.get_object(s.b, uri, 1024)
    with pytest.raises(KeyNotTenants):
        s.adapter.head_object(s.b, uri)
    assert s.sent == [], "the adapter refuses before any request"
    RESULTS.passed("shared_layout_cross_tenant_mitigation_through_the_adapter")
def test_negative_fixture_over_broad_data_readiness_grant(garage, scenarios):
    s = scenarios[sc.SHARED]
    raw_key = f"{s.a}/raw/documents/{uuid.uuid4()}/{'ef' * 32}.pdf"
    garage.client("legacy-integration").put_object(Bucket=s.raw_bucket, Key=raw_key, Body=b"%PDF-1.7 FICTIONAL")
    garage.create_key("data-readiness-over-broad")
    garage.allow(s.raw_bucket, "data-readiness-over-broad", True, False)
    garage.allow(s.text_bucket, "data-readiness-over-broad", True, True)
    violations = sc.raw_bucket_denial(garage.client("data-readiness-over-broad"), s.raw_bucket, raw_key, s.text_bucket,
                                      f"{s.a}/text/documents/probe.txt")
    # Each over-granted operation is reported.
    for what in ("GetObject on the raw bucket", "ListBucket on the raw bucket", "PutObject on the text bucket", "DeleteObject on the text bucket"):
        assert any(v.startswith(what) for v in violations), (what, violations)
    RESULTS.passed("negative_fixture_over_broad_data_readiness_grant")
def test_negative_fixture_over_broad_tenant_grant(garage, scenarios):
    s = scenarios[sc.DEDICATED]
    uri, _, _ = put_text(garage, s, s.a)
    bucket, key = uri[5:].split("/", 1)
    garage.create_key("tenant-b-over-broad")
    garage.allow(s.text_bucket, "tenant-b-over-broad", True, False)
    assert sc.cross_tenant_read(garage.client("tenant-b-over-broad"), bucket, key) != [], \
        "a tenant key granted tenant A's bucket must fail the cross-tenant check"
    RESULTS.passed("negative_fixture_over_broad_tenant_grant")
def test_capability_flag():
    assert sc.GARAGE.prefix_policies is False
    assert sc.GARAGE.store_cross_tenant_applies(sc.SHARED) is False, "not applicable, never passed"
    assert sc.GARAGE.store_cross_tenant_applies(sc.DEDICATED) is True
    assert sc.SEAWEEDFS.store_cross_tenant_applies(sc.SHARED) is True
    RESULTS.passed("capability_flag")

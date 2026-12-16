"""Task 6.12a unit tests of the layout resolver and the read-only adapter (no containers): the layout rules, the bucket and
key checks that run before any request, the error mapping, and the shape of the adapter. All data is fictional."""
from __future__ import annotations
import io
import uuid
import pytest
from botocore.exceptions import ClientError, ConnectTimeoutError, EndpointConnectionError
from app.data_readiness import storage
from app.data_readiness.storage import (BucketNotTenants, KeyNotTenants, LayoutConfigurationError, LayoutRefused, LayoutResolver, ObjectMissing, StorageAccessDenied,
                                        StorageProvider, StorageRefused, StorageSettings, StorageUnavailable)
TENANT_A, TENANT_B = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
DOC, SHA = str(uuid.UUID(int=7)), "ab" * 32
DEDICATED_ENTRY = {"storage.layout": "dedicated", "storage.layout.reason": "physical-isolation", "storage.layout.approval-ref": "DEC-2026-12-01-fictional-1",
                   "storage.layout.approved-at": "2026-12-01"}
def resolver(entries: dict | None = None, tenants=(TENANT_A, TENANT_B), env: str = "dev") -> LayoutResolver:
    entries = entries or {}
    return LayoutResolver(env, tenants, lambda tenant: (entries.get(tenant), 3 if tenant in entries else None), lambda: 1000.0)
def text_uri(bucket: str, tenant: str = TENANT_A, role: str = "text", ext: str = "txt") -> str:
    return f"s3://{bucket}/{tenant}/{role}/documents/{DOC}/{SHA}.{ext}"
class FakeClient:
    def __init__(self, error: Exception | None = None, body: bytes = b"text"):
        self.error, self.body, self.calls = error, body, []
    def get_object(self, **kwargs):
        self.calls.append(("get_object", kwargs))
        if self.error:
            raise self.error
        return {"Body": io.BytesIO(self.body)}
    def head_object(self, **kwargs):
        self.calls.append(("head_object", kwargs))
        if self.error:
            raise self.error
        return {"ContentLength": len(self.body)}
class Spy:
    """A client factory and a credential source that record whether they were used."""
    def __init__(self, client: FakeClient | None = None):
        self.client, self.factory_calls, self.credential_calls = client or FakeClient(), [], []
    def credentials(self, tenant):
        self.credential_calls.append(tenant)
        return "FICT-KEY-ID", "FICT-SECRET"
    def factory(self, *args, **kwargs):
        self.factory_calls.append((args, kwargs))
        return self.client
def provider(layouts: LayoutResolver, spy: Spy) -> StorageProvider:
    return StorageProvider(layouts, StorageSettings("http://fictional-store:3900", "garage", True), spy.credentials, spy.factory,
                           process_id="data-readiness/storage-adapter")
def client_error(code: str, status: int = 400) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": "fictional"}, "ResponseMetadata": {"HTTPStatusCode": status}}, "GetObject")
# ------------------------------------------------------------------------------------------------ layout rules
def test_a_tenant_without_an_entry_is_shared_and_the_buckets_follow_the_layout():
    layout = resolver().layout(TENANT_A)
    assert (layout.layout, layout.version, layout.loaded_at) == ("shared", None, 1000.0)
    assert (layout.text_bucket, layout.raw_bucket) == ("autoreliance-text-dev", "autoreliance-raw-dev")
def test_a_dedicated_tenant_gets_its_own_bucket_pair_and_the_other_tenant_stays_shared():
    layouts = resolver({TENANT_A: DEDICATED_ENTRY})
    dedicated = layouts.layout(TENANT_A)
    assert (dedicated.text_bucket, dedicated.raw_bucket, dedicated.version) == (
        f"autoreliance-text-dev-{TENANT_A}", f"autoreliance-raw-dev-{TENANT_A}", 3)
    assert layouts.layout(TENANT_B).text_bucket == "autoreliance-text-dev"
@pytest.mark.parametrize("drop,reason", [("storage.layout.reason", "layout-dedicated-without-reason"),
                                         ("storage.layout.approval-ref", "layout-dedicated-without-approval"),
                                         ("storage.layout.approved-at", "layout-dedicated-without-approval-date")])
def test_a_dedicated_entry_without_its_reason_approval_or_date_stops_startup(drop, reason):
    # Task 7.12: one invalid entry fails the resolver (and so the process), as in legacy-integration; the message names the tenant
    # and the field and never a value.
    entry = {k: v for k, v in DEDICATED_ENTRY.items() if k != drop}
    with pytest.raises(LayoutConfigurationError) as failed:
        resolver({TENANT_A: entry})
    assert (failed.value.reason, failed.value.tenant) == (reason, TENANT_A) and drop in str(failed.value)
@pytest.mark.parametrize("entry", [{"storage.layout": "Dedicated"}, {"storage.layout": ""}, {"storage.layout": "per-tenant"}])
def test_an_unknown_layout_value_stops_startup(entry):
    with pytest.raises(LayoutConfigurationError) as failed:
        resolver({TENANT_A: entry})
    assert failed.value.reason == "layout-invalid"
@pytest.mark.parametrize("reason", ["  ", "cheaper", "Physical-Isolation", None])
def test_a_dedicated_entry_with_a_reason_outside_the_three_stops_startup(reason):
    with pytest.raises(LayoutConfigurationError):
        resolver({TENANT_A: {**DEDICATED_ENTRY, "storage.layout.reason": reason}})
@pytest.mark.parametrize("approval", ["DEC-1", "FICT-APPROVAL-1", "DEC-2026-12-01", "DEC-2026-12-01-", "DEC-2026-13-01-x", "DEC-2026-02-30-x",
                                      "DEC-2026-12-01-Upper", "DEC-2026-12-01-a--b", "dec-2026-12-01-x", " DEC-2026-12-01-x",
                                      "DEC-2026-12-01-x\n", "DEC-26-12-01-x", 7])
def test_the_approval_reference_is_a_decision_record_id_with_a_real_date(approval):
    with pytest.raises(LayoutConfigurationError) as failed:
        resolver({TENANT_A: {**DEDICATED_ENTRY, "storage.layout.approval-ref": approval}})
    assert "storage.layout.approval-ref" in str(failed.value) and (not isinstance(approval, str) or approval.strip() not in str(failed.value))
@pytest.mark.parametrize("approved_at", ["", " ", "yesterday", "2026-12-32", "2026-02-30", "2026-12-1", "2026-12-01T09:30:00", "12/01/2026",
                                         "2026-12-01 09:30:00Z", "2026-12-01T25:00:00Z", None])
def test_the_approval_date_is_a_date_or_a_timestamp_with_an_offset(approved_at):
    with pytest.raises(LayoutConfigurationError) as failed:
        resolver({TENANT_A: {**DEDICATED_ENTRY, "storage.layout.approved-at": approved_at}})
    assert failed.value.reason == "layout-dedicated-without-approval-date"
@pytest.mark.parametrize("approved_at", ["2026-12-01", "2026-12-01T09:30:00Z", "2026-12-01T09:30:00+01:00", "2026-12-01T09:30:00.250Z"])
def test_a_valid_approval_date_is_kept(approved_at):
    assert resolver({TENANT_A: {**DEDICATED_ENTRY, "storage.layout.approved-at": approved_at}}).layout(TENANT_A).approved_at == approved_at
@pytest.mark.parametrize("reason", ["physical-isolation", "cost-allocation", "retention-profile"])
def test_each_of_the_three_reasons_is_accepted(reason):
    layout = resolver({TENANT_A: {**DEDICATED_ENTRY, "storage.layout.reason": reason,
                                  "storage.layout.approval-ref": "DEC-2026-12-01-retention-profile-acme-1"}}).layout(TENANT_A)
    assert (layout.layout, layout.reason) == ("dedicated", reason)
def test_a_tenant_that_was_not_loaded_is_refused_and_never_guessed_as_shared():
    with pytest.raises(LayoutRefused) as refused:
        resolver(tenants=(TENANT_A,)).layout(TENANT_B)
    assert refused.value.reason == "layout-unknown-tenant"
def test_the_layout_is_read_once_per_tenant_however_often_it_is_used():
    reads = []
    layouts = LayoutResolver("dev", [TENANT_A, TENANT_B], lambda tenant: (reads.append(tenant), (None, 1))[1])
    for _ in range(50):
        layouts.layout(TENANT_A), layouts.layout(TENANT_B)
    assert sorted(reads) == sorted([TENANT_A, TENANT_B])
@pytest.mark.parametrize("env", ["", "D", "toolongenv", "dev-1", "d"])
def test_the_environment_name_is_two_to_eight_lowercase_letters_or_digits(env):
    with pytest.raises(ValueError):
        resolver(env=env)
# ------------------------------------------------------------------------------------------------ checks before any request
def refusals(layouts: LayoutResolver):
    text = layouts.layout(TENANT_A).text_bucket
    return [
        (text_uri("autoreliance-text-dev-" + TENANT_B), BucketNotTenants),
        (text_uri("autoreliance-raw-dev"), BucketNotTenants),
        (text_uri("autoreliance-text-other"), BucketNotTenants),
        (text_uri(text, TENANT_B), KeyNotTenants),
        (text_uri(text, role="raw"), KeyNotTenants),
        (f"s3://{text}/{TENANT_A}/text/other/{SHA}.txt", KeyNotTenants),
        (f"s3://{text}/{TENANT_A}/text/documents/../{TENANT_B}/text/documents/{DOC}/{SHA}.txt", KeyNotTenants),
        (f"s3://{text}/text/documents/{DOC}/{SHA}.txt", KeyNotTenants),
        (f"https://{text}/{TENANT_A}/text/documents/{DOC}/{SHA}.txt", StorageRefused),
        (f"s3://{text}", StorageRefused),
        ("", StorageRefused),
    ]
@pytest.mark.parametrize("entries", [{}, {TENANT_A: DEDICATED_ENTRY}], ids=["shared", "dedicated"])
def test_a_wrong_bucket_or_key_is_refused_before_a_credential_is_read_or_a_request_is_sent(entries):
    layouts, spy = resolver(entries), Spy()
    adapter = provider(layouts, spy)
    for uri, expected in refusals(layouts):
        for call in (lambda u=uri: adapter.get_object(TENANT_A, u, 100), lambda u=uri: adapter.head_object(TENANT_A, u)):
            with pytest.raises(expected):
                call()
    assert spy.credential_calls == [] and spy.factory_calls == [] and spy.client.calls == []
@pytest.mark.parametrize("entries", [{}, {TENANT_A: DEDICATED_ENTRY}], ids=["shared", "dedicated"])
def test_the_tenants_own_text_object_is_read_with_its_credential_and_one_client(entries):
    layouts, spy = resolver(entries), Spy(FakeClient(body=b"abc"))
    adapter = provider(layouts, spy)
    uri = text_uri(layouts.layout(TENANT_A).text_bucket)
    assert adapter.get_object(TENANT_A, uri, 10) == b"abc" and adapter.head_object(TENANT_A, uri) == 3
    assert spy.credential_calls == [TENANT_A] and len(spy.factory_calls) == 1, "one credential read and one client per tenant"
    assert [name for name, _ in spy.client.calls] == ["get_object", "head_object"]
    assert spy.client.calls[0][1] == {"Bucket": layouts.layout(TENANT_A).text_bucket, "Key": uri.split("/", 3)[3]}
def test_a_tenant_without_a_layout_is_refused_before_any_request():
    spy = Spy()
    with pytest.raises(LayoutRefused):
        provider(resolver(tenants=(TENANT_A,)), spy).get_object(TENANT_B, text_uri("autoreliance-text-dev", TENANT_B), 10)
    assert spy.credential_calls == [] and spy.factory_calls == []
def test_the_raw_identifier_check_uses_the_raw_bucket_and_never_a_request():
    layout = resolver({TENANT_A: DEDICATED_ENTRY}).layout(TENANT_A)
    uri = text_uri(layout.raw_bucket, role="raw", ext="pdf")
    assert layout.check_raw_identifier(uri)[0] == layout.raw_bucket
    with pytest.raises(BucketNotTenants):
        layout.check_raw_identifier(text_uri("autoreliance-raw-dev", role="raw", ext="pdf"))
    with pytest.raises(KeyNotTenants):
        layout.check_raw_identifier(text_uri(layout.raw_bucket, TENANT_B, role="raw", ext="pdf"))
# ------------------------------------------------------------------------------------------------ errors and shape
@pytest.mark.parametrize("error,expected", [
    (client_error("AccessDenied", 403), StorageAccessDenied), (client_error("403", 403), StorageAccessDenied),
    (client_error("InvalidAccessKeyId", 403), StorageAccessDenied), (client_error("NoSuchBucket", 404), StorageAccessDenied),
    (client_error("NoSuchKey", 404), ObjectMissing), (client_error("404", 404), ObjectMissing), (client_error("NotFound", 404), ObjectMissing),
    (client_error("InternalError", 500), StorageUnavailable), (client_error("SlowDown", 503), StorageUnavailable),
    (EndpointConnectionError(endpoint_url="http://fictional-store:3900"), StorageUnavailable),
    (ConnectTimeoutError(endpoint_url="http://fictional-store:3900"), StorageUnavailable), (ConnectionResetError("reset"), StorageUnavailable),
])
def test_store_errors_map_to_a_stable_reason(error, expected):
    layouts, spy = resolver(), Spy(FakeClient(error))
    uri = text_uri("autoreliance-text-dev")
    for call in (lambda: provider(layouts, spy).get_object(TENANT_A, uri, 10), lambda: provider(layouts, spy).head_object(TENANT_A, uri)):
        with pytest.raises(expected) as raised:
            call()
        assert raised.value.reason == expected.reason and "fictional" not in str(raised.value), "the reason carries no store text"
def test_a_denied_put_is_never_followed_by_a_request_on_its_connection():
    # Garage answers a denied PutObject with 403 before it has read the body and keeps the connection; under load the next request on
    # it fails with "Bad request: Unknown method". The conformance helper closes the client right after the denied put.
    from botocore.exceptions import ClientError
    from storage_conformance import raw_bucket_denial
    calls = []
    class Denying:
        def __getattr__(self, name):
            def call(**kwargs):
                calls.append(name)
                if name == "close":
                    return None
                raise ClientError({"Error": {"Code": "AccessDenied", "Message": "fictional"}, "ResponseMetadata": {"HTTPStatusCode": 403}}, name)
            return call
    assert raw_bucket_denial(Denying(), "raw-bucket", "k", "text-bucket", "t") == []
    assert calls == ["get_object", "list_objects_v2", "put_object", "close", "delete_object"]
def test_the_adapter_has_get_and_head_on_the_text_role_and_nothing_else():
    public = {name for name in dir(StorageProvider) if not name.startswith("_")}
    assert public == {"get_object", "head_object"}, "process_id and layouts are attributes, not operations"
    import inspect
    source = inspect.getsource(storage)
    for forbidden in ("put_object", "delete_object", "list_objects", "list_objects_v2", "upload_", "copy_object", "create_bucket"):
        assert forbidden not in source, forbidden
def test_the_client_is_built_with_when_required_checksums_and_path_style():
    config = storage.client_config()
    assert (config.request_checksum_calculation, config.response_checksum_validation) == ("when_required", "when_required")
    assert config.s3 == {"addressing_style": "path"}
    layouts, spy = resolver(), Spy()
    provider(layouts, spy).head_object(TENANT_A, text_uri("autoreliance-text-dev"))
    (args, kwargs), = spy.factory_calls
    assert args == ("s3",) and kwargs["endpoint_url"] == "http://fictional-store:3900" and kwargs["region_name"] == "garage"
    assert kwargs["config"].s3 == {"addressing_style": "path"}
def test_a_body_larger_than_the_limit_is_cut_at_one_byte_over_it():
    layouts, spy = resolver(), Spy(FakeClient(body=b"x" * 500))
    assert len(provider(layouts, spy).get_object(TENANT_A, text_uri("autoreliance-text-dev"), 100)) == 101
# ------------------------------------------------------------------------------------------------ Vault readers
class FakeKv:
    def __init__(self, secrets: dict):
        self.secrets, self.reads = secrets, []
    def read_secret_version(self, path, mount_point, raise_on_deleted_version):
        from hvac.exceptions import InvalidPath
        self.reads.append(f"{mount_point}/{path}")
        if f"{mount_point}/{path}" not in self.secrets:
            raise InvalidPath()
        return {"data": {"data": self.secrets[f"{mount_point}/{path}"], "metadata": {"version": 4}}}
class FakeVault:
    def __init__(self, secrets: dict):
        self.kv = FakeKv(secrets)
        self.secrets = type("S", (), {"kv": type("K", (), {"v2": self.kv})()})()
def test_layout_settings_and_credentials_come_from_the_vault_paths_of_the_design():
    vault = FakeVault({f"kv/tenants/{TENANT_A}/storage/layout": DEDICATED_ENTRY, "kv/platform/storage/settings":
                       {"endpoint": "http://garage:3900", "region": "garage", "pathStyle": "true"},
                       f"kv/tenants/{TENANT_A}/storage/data-readiness": {"accessKeyId": "FICT-ID", "secretAccessKey": "FICT-SECRET"}})
    layouts = LayoutResolver.from_vault(vault, "dev", [TENANT_A, TENANT_B])
    assert layouts.layout(TENANT_A).layout == "dedicated" and layouts.layout(TENANT_A).version == 4
    assert layouts.layout(TENANT_B).layout == "shared" and layouts.layout(TENANT_B).version is None
    assert storage.load_settings(vault) == StorageSettings("http://garage:3900", "garage", True)
    assert storage.credential_from_vault(vault)(TENANT_A) == ("FICT-ID", "FICT-SECRET")
    with pytest.raises(StorageAccessDenied):
        storage.credential_from_vault(vault)(TENANT_B)
def test_the_vault_is_not_read_again_after_initialization():
    vault = FakeVault({})
    layouts = LayoutResolver.from_vault(vault, "dev", [TENANT_A])
    before = len(vault.kv.reads)
    for _ in range(20):
        layouts.layout(TENANT_A).text_bucket
    assert len(vault.kv.reads) == before == 1

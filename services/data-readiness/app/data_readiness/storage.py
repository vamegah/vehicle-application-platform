"""The read-only object-store adapter and the storage layout resolver of data-readiness (task 6.12a; ADR-012, ADR-014,
ADR-018, ADR-021).
Layout: `kv/tenants/<tenantId>/storage/layout` holds `storage.layout` (`shared`, the default, or `dedicated`) and, for
`dedicated`, `storage.layout.reason` (physical-isolation, cost-allocation, or retention-profile), `storage.layout.approval-ref`
(the decision-record ID `DEC-YYYY-MM-DD-<slug>` in `docs/decisions/`), and `storage.layout.approved-at` (an ISO-8601 date or
a timestamp with an offset). A `dedicated` entry without all three, or any other layout value, is a configuration error and
building the resolver raises `LayoutConfigurationError`, so the process does not start (task 7.12, the same rule as
legacy-integration); the error names the tenant and the field, never a value. The layout of every authorized tenant
is read from Vault once, when the resolver is built, and kept with its Vault version and load time; there is no refresh,
no TTL, and no Vault read on a request. A tenant that was not loaded is refused (fail closed), never guessed as `shared`.
Buckets: `autoreliance-text-<env>` and `autoreliance-raw-<env>` (shared), with `-<tenantId>` appended (dedicated).
Keys: a key is refused unless it is under `<tenantId>/<role>/documents/` with something after it, is at most 1024 characters (UTF-16
code units, as the Java adapter counts them), and holds no empty, `.`, or `..` segment, no backslash, and no control character: the
same rules as `ObjectKeys.check` of legacy-integration (open item, 2026-12-16; `libs/test-vectors/storage-key-check.json` runs on both),
except that this adapter reads documents only and so also requires the `documents/` segment.
Adapter: `StorageProvider` has `get_object` and `head_object` on the text bucket only. There is no write, delete, list, or
raw-role code path, and every call checks the bucket and key against the tenant's layout before a request is sent. The
tenant's own read-only credential comes from `kv/tenants/<tenantId>/storage/data-readiness`, the endpoint, region and
path-style flag from `kv/platform/storage/settings`; neither is logged, and a client is built once per tenant."""
from __future__ import annotations
import re
import threading
from datetime import date, datetime
import time
import uuid
from dataclasses import dataclass
from typing import Callable, Iterable
import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
SETTINGS_PATH = "kv/platform/storage/settings"
LAYOUT_PATH = "kv/tenants/{tenant}/storage/layout"
CREDENTIAL_PATH = "kv/tenants/{tenant}/storage/data-readiness"
SHARED, DEDICATED = "shared", "dedicated"
_ENV = re.compile(r"^[a-z0-9]{2,8}$")
REASONS = frozenset({"physical-isolation", "cost-allocation", "retention-profile"})
APPROVAL_REF = re.compile(r"^DEC-(\d{4}-\d{2}-\d{2})-[a-z0-9]+(-[a-z0-9]+)*\Z")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}\Z")
_TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})\Z")
_S3_URI = re.compile(r"^s3://([^/]+)/(.+)$")
MAX_KEY_LENGTH = 1024  # UTF-16 code units, as the Java adapter counts
class StorageError(Exception):
    """Base of every adapter failure; `reason` is a stable, value-free code."""
    reason = "storage-error"
    def __init__(self, reason: str | None = None):
        super().__init__(reason or self.reason)
        self.reason = reason or self.reason
class StorageRefused(StorageError):
    """The adapter refused the operation before any request was sent."""
    reason = "storage-refused"
class BucketNotTenants(StorageRefused):
    reason = "bucket-not-tenants"
class KeyNotTenants(StorageRefused):
    reason = "key-not-tenants"
class LayoutRefused(StorageRefused):
    """The tenant has no usable layout: it is unknown to the cache."""
    reason = "layout-refused"
class LayoutConfigurationError(RuntimeError):
    """A layout entry is invalid: building the resolver fails, so the process does not start (fail closed). `reason` is a
    stable code; the message names the tenant and the field, never a value."""
    def __init__(self, tenant: str, reason: str, field: str):
        super().__init__(f"tenant {tenant}: {reason} ({field})")
        self.tenant, self.reason = tenant, reason
def valid_approval_ref(value) -> bool:
    match = APPROVAL_REF.match(value) if isinstance(value, str) else None
    return match is not None and _real_date(match.group(1))
def valid_approved_at(value) -> bool:
    if not isinstance(value, str):
        return False
    if _DATE.match(value):
        return _real_date(value)
    if not _TIMESTAMP.match(value):
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True
def _real_date(value: str) -> bool:
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True
class StorageAccessDenied(StorageError):
    reason = "storage-access-denied"
class StorageUnavailable(StorageError):
    reason = "storage-unavailable"
class ObjectMissing(StorageError):
    reason = "text-object-missing"
def key_in_prefix(key: str, prefix: str) -> bool:
    """Whether the key is under the prefix with something after it and is a plain object key: at most MAX_KEY_LENGTH UTF-16 code
    units, no backslash or control character, and no empty, `.`, or `..` segment (so no traversal can leave the prefix). The rules of
    `ObjectKeys.check` of legacy-integration."""
    if not key.startswith(prefix) or len(key) <= len(prefix) or len(key.encode("utf-16-le", "surrogatepass")) // 2 > MAX_KEY_LENGTH:
        return False
    if "\\" in key or any(ord(c) < 0x20 or ord(c) == 0x7F for c in key):
        return False
    return all(segment not in ("", ".", "..") for segment in key.split("/"))
@dataclass(frozen=True)
class TenantLayout:
    tenant_id: str
    layout: str  # shared | dedicated
    env: str
    version: int | None  # the Vault KV v2 version of the layout entry; None when the tenant has no entry
    loaded_at: float
    reason: str | None = None  # storage.layout.reason, storage.layout.approval-ref, storage.layout.approved-at (dedicated only)
    approval_ref: str | None = None
    approved_at: str | None = None
    @property
    def suffix(self) -> str:
        return f"-{self.tenant_id}" if self.layout == DEDICATED else ""
    @property
    def text_bucket(self) -> str:
        return f"autoreliance-text-{self.env}{self.suffix}"
    @property
    def raw_bucket(self) -> str:
        return f"autoreliance-raw-{self.env}{self.suffix}"
    def check_text_uri(self, uri: str) -> tuple[str, str]:
        """(bucket, key) of a text object URI of this tenant; raises before anything is requested."""
        return self._check(uri, self.text_bucket, "text")
    def check_raw_identifier(self, uri: str) -> tuple[str, str]:
        """The same check for the raw `objectStoreUri`, which is only an identifier: it is never requested."""
        return self._check(uri, self.raw_bucket, "raw")
    def _check(self, uri: str, bucket: str, role: str) -> tuple[str, str]:
        match = _S3_URI.match(uri) if isinstance(uri, str) else None
        if match is None:
            raise StorageRefused("uri-malformed")
        found_bucket, key = match.groups()
        if found_bucket != bucket:
            raise BucketNotTenants()
        if not key_in_prefix(key, f"{self.tenant_id}/{role}/documents/"):
            raise KeyNotTenants()
        return found_bucket, key
class LayoutResolver:
    """Per-tenant layouts, loaded once. `read` returns (entry or None, vault version or None) for a tenant."""
    def __init__(self, env: str, tenants: Iterable[str], read: Callable[[str], tuple[dict | None, int | None]],
                 clock: Callable[[], float] = time.time):
        if not _ENV.match(env or ""):
            raise ValueError("the environment name is 2 to 8 lowercase letters or digits")
        self.env = env
        self._layouts: dict[str, TenantLayout] = {}
        for tenant in sorted({str(uuid.UUID(t)) for t in tenants}):
            entry, version = read(tenant)
            layout = self._layout_of(tenant, entry)
            details = ((entry or {}).get("storage.layout.reason"), (entry or {}).get("storage.layout.approval-ref"),
                       (entry or {}).get("storage.layout.approved-at")) if layout == DEDICATED else (None, None, None)
            self._layouts[tenant] = TenantLayout(tenant, layout, env, version, clock(), *details)
    @staticmethod
    def _layout_of(tenant: str, entry: dict | None) -> str:
        value = (entry or {}).get("storage.layout", SHARED)
        if value == SHARED:
            return SHARED
        if value != DEDICATED:
            raise LayoutConfigurationError(tenant, "layout-invalid", "storage.layout")
        if entry.get("storage.layout.reason") not in REASONS:
            raise LayoutConfigurationError(tenant, "layout-dedicated-without-reason", "storage.layout.reason")
        if not valid_approval_ref(entry.get("storage.layout.approval-ref")):
            raise LayoutConfigurationError(tenant, "layout-dedicated-without-approval", "storage.layout.approval-ref")
        if not valid_approved_at(entry.get("storage.layout.approved-at")):
            raise LayoutConfigurationError(tenant, "layout-dedicated-without-approval-date", "storage.layout.approved-at")
        return DEDICATED
    @classmethod
    def from_vault(cls, client, env: str, tenants: Iterable[str]) -> "LayoutResolver":
        return cls(env, tenants, lambda tenant: _read_layout(client, tenant))
    def layout(self, tenant: str) -> TenantLayout:
        """The tenant's layout; LayoutRefused for a tenant that was not loaded (never guessed as shared)."""
        if tenant in self._layouts:
            return self._layouts[tenant]
        raise LayoutRefused("layout-unknown-tenant")
    def snapshot(self) -> dict[str, TenantLayout]:
        return dict(self._layouts)
def _read_kv(client, path: str) -> tuple[dict | None, int | None]:
    from hvac.exceptions import InvalidPath
    mount, _, secret = path.partition("/")
    try:
        response = client.secrets.kv.v2.read_secret_version(path=secret, mount_point=mount, raise_on_deleted_version=True)
    except InvalidPath:
        return None, None
    return response["data"]["data"], response["data"]["metadata"].get("version")
def _read_layout(client, tenant: str) -> tuple[dict | None, int | None]:
    return _read_kv(client, LAYOUT_PATH.format(tenant=tenant))
@dataclass(frozen=True)
class StorageSettings:
    endpoint: str
    region: str
    path_style: bool
def load_settings(client) -> StorageSettings:
    data, _ = _read_kv(client, SETTINGS_PATH)
    if not data or not data.get("endpoint") or not data.get("region"):
        raise RuntimeError(f"{SETTINGS_PATH} has no endpoint and region")
    return StorageSettings(data["endpoint"], data["region"], str(data.get("pathStyle", "true")).lower() == "true")
def credential_from_vault(client) -> Callable[[str], tuple[str, str]]:
    def read(tenant: str) -> tuple[str, str]:
        data, _ = _read_kv(client, CREDENTIAL_PATH.format(tenant=tenant))
        if not data or not data.get("accessKeyId") or not data.get("secretAccessKey"):
            raise StorageAccessDenied("storage-credential-missing")
        return data["accessKeyId"], data["secretAccessKey"]
    return read
def client_config(path_style: bool = True) -> Config:
    return Config(request_checksum_calculation="when_required", response_checksum_validation="when_required",
                  s3={"addressing_style": "path" if path_style else "virtual"},
                  connect_timeout=5, read_timeout=30, retries={"max_attempts": 1, "mode": "standard"})
_DENIED = {"AccessDenied", "403", "Forbidden", "InvalidAccessKeyId", "SignatureDoesNotMatch", "AllAccessDisabled", "NoSuchBucket"}
_MISSING = {"NoSuchKey", "404", "NotFound"}
class StorageProvider:
    """Read-only access to the text bucket. `credentials` is read at the first use of a tenant and the client is kept. The adapter
    names its process (task 6.15) and refuses to build when the layout cache registry does not list it."""
    def __init__(self, layouts: LayoutResolver, settings: StorageSettings, credentials: Callable[[str], tuple[str, str]],
                 client_factory: Callable[..., object] | None = None, *, process_id: str, registry: dict | None = None):
        from .layout_registry import require_registered
        require_registered(process_id, registry)
        self.process_id, self.layouts = process_id, layouts
        self._layouts, self._settings, self._credentials = layouts, settings, credentials
        self._factory = client_factory or boto3.client
        self._clients: dict[str, object] = {}
        self._lock = threading.Lock()
    def get_object(self, tenant: str, uri: str, max_bytes: int) -> bytes:
        """The bytes of a text object of the tenant; at most max_bytes + 1 are read, so the caller can detect an oversize body."""
        bucket, key = self._layouts.layout(tenant).check_text_uri(uri)
        try:
            response = self._client(tenant).get_object(Bucket=bucket, Key=key)
            body = response["Body"]
            try:
                return body.read(max_bytes + 1)
            finally:
                body.close()
        except StorageError:
            raise
        except (ClientError, BotoCoreError, OSError) as error:
            raise _map(error) from None
    def head_object(self, tenant: str, uri: str) -> int:
        """The size in bytes of a text object of the tenant."""
        bucket, key = self._layouts.layout(tenant).check_text_uri(uri)
        try:
            return int(self._client(tenant).head_object(Bucket=bucket, Key=key)["ContentLength"])
        except StorageError:
            raise
        except (ClientError, BotoCoreError, OSError) as error:
            raise _map(error) from None
    def _client(self, tenant: str):
        with self._lock:
            client = self._clients.get(tenant)
            if client is None:
                access_key, secret_key = self._credentials(tenant)
                client = self._factory("s3", endpoint_url=self._settings.endpoint, region_name=self._settings.region,
                                       aws_access_key_id=access_key, aws_secret_access_key=secret_key,
                                       config=client_config(self._settings.path_style))
                self._clients[tenant] = client
            return client
def _map(error: Exception) -> StorageError:
    if isinstance(error, ClientError):
        code = str(error.response.get("Error", {}).get("Code", ""))
        status = int(error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0)
        if code in _MISSING or (status == 404 and code != "NoSuchBucket"):
            return ObjectMissing()
        if code in _DENIED or status in (401, 403):
            return StorageAccessDenied()
        return StorageUnavailable()
    return StorageUnavailable()

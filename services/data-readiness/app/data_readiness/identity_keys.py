"""Per-tenant identity hashing keys of the Entity_Resolver (task 6.2). Each tenant has a random 32-byte HMAC-SHA256
key at kv/tenants/<tenantId>/identity/hmac (field `key`, base64), seeded by vault-init in local development. The
key is read from Vault once per tenant and process and then served from memory: the resolver never reads Vault per
record. The key is the identity of every stored hash, so it is never rotated in Phase 1 (rotating it would split
every canonical entity in two)."""
from __future__ import annotations
import base64
import binascii
import threading
import uuid
from typing import Callable, Protocol
import hvac
from . import config
KEY_PATH = "kv/tenants/{tenant_id}/identity/hmac"
KEY_BYTES = 32
class IdentityKeys(Protocol):
    def key(self, tenant_id: str) -> bytes: ...
class VaultIdentityKeys:
    def __init__(self, client: Callable[[], hvac.Client] = config.vault_client):
        self._client, self._keys, self._lock = client, {}, threading.Lock()
    def key(self, tenant_id: str) -> bytes:
        tenant = str(uuid.UUID(tenant_id))
        with self._lock:
            cached = self._keys.get(tenant)
            if cached is None:
                data = config.read_kv(self._client(), KEY_PATH.format(tenant_id=tenant))
                cached = self._keys[tenant] = decode_key(data.get("key"))
            return cached
def decode_key(value) -> bytes:
    if not isinstance(value, str):
        raise RuntimeError("the identity key secret has no key field")
    try:
        key = base64.b64decode(value, validate=True)
    except binascii.Error:
        raise RuntimeError("the identity key is not base64") from None
    if len(key) != KEY_BYTES:
        raise RuntimeError(f"the identity key must be {KEY_BYTES} bytes")
    return key

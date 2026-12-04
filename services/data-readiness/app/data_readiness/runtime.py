"""Process-wide resources of data-readiness (task 6.7a), each created on first use so that the API starts, and answers
its health probe, with no Vault, database, or broker reachable (task 1.1 independence). Secrets come from Vault only:
the database credential of the data_readiness role, the Redis_Broker connection string, the per-tenant identity keys,
and the public keys of the Internal_Principal signer (transit key, read-only). Tests build a Runtime of their own."""
from __future__ import annotations
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from functools import lru_cache
from typing import Callable
import psycopg
from autoreliance_api import CursorCodec, codec_from_fields
from autoreliance_api.cursors import VAULT_PATH as CURSOR_KEY_PATH
from autoreliance_tenancy import PrincipalVerifier, VaultTransitKeys
from autoreliance_tenancy.db import TenantDb
from . import config
from .identity_keys import IdentityKeys, VaultIdentityKeys
from .resolver import EntityResolver
SCHEMA = "data_readiness"
@dataclass
class Runtime:
    tenant_db: TenantDb
    keys: IdentityKeys
    resolver: EntityResolver
    verifier: PrincipalVerifier
    enqueue: Callable[[str, str], None]  # (tenant id, ingestion id): ask a worker to normalize the ingestion
    cursors: Callable[[], CursorCodec]  # the signing codec of list cursors; reads Vault on first use (task 6.7b)
class LazyKeys:
    """The transit public keys, read from Vault when the first principal arrives."""
    def __init__(self):
        self._keys, self._lock = None, threading.Lock()
    def find(self, kid: str):
        with self._lock:
            if self._keys is None:
                self._keys = VaultTransitKeys(config.vault_client())
        return self._keys.find(kid)
class LazyCursors:
    """The cursor signing keys (kv/platform/api/cursor-signing), read from Vault when the first list request arrives and
    kept for the life of the process, as the API library prescribes."""
    def __init__(self):
        self._codec, self._lock = None, threading.Lock()
    def __call__(self) -> CursorCodec:
        with self._lock:
            if self._codec is None:
                self._codec = codec_from_fields(config.read_kv(config.vault_client(), f"kv/{CURSOR_KEY_PATH}"))
            return self._codec
def _database() -> TenantDb:
    credential = config.db_credential(config.DB_PATH_ENV)
    if credential.username != SCHEMA:
        raise RuntimeError("data-readiness connects to PostgreSQL as the data_readiness role only")
    @contextmanager
    def connection():
        conn = psycopg.connect(host=credential.host, port=credential.port, dbname=credential.database, user=credential.username,
                               password=credential.password)
        try:
            yield conn
        finally:
            conn.close()
    return TenantDb(connection)
def _enqueue(tenant_id: str, ingestion_id: str) -> None:
    from .celery_app import NORMALIZE_TASK  # Celery is imported on the first enqueue, never when the API starts (ADR-009)
    _celery().send_task(NORMALIZE_TASK, args=[tenant_id, ingestion_id])
@lru_cache(maxsize=1)
def _celery():
    from .celery_app import create_celery
    return create_celery(config.broker_url())
@lru_cache(maxsize=1)
def default() -> Runtime:
    keys = VaultIdentityKeys()
    return Runtime(_database(), keys, EntityResolver(keys), PrincipalVerifier(LazyKeys()), _enqueue, LazyCursors())

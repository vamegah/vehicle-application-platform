"""Runtime configuration of the data-readiness processes (task 6.1). Secrets come from Vault only (security.md): the
process reads its Vault token from a file (AUTORELIANCE_VAULT_AUTH_FILE; in compose, the per-service token that
vault-init writes to a shared volume) and then the KV v2 paths named by environment variables. Nothing here holds a
connection string or credential in code."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import hvac

BROKER_PATH_ENV = "AUTORELIANCE_REDIS_BROKER_VAULT_PATH"
RELAY_DB_PATH_ENV = "AUTORELIANCE_DB_RELAY_VAULT_PATH"
DB_PATH_ENV = "AUTORELIANCE_DB_VAULT_PATH"  # the data_readiness role (task 6.7a); the relay has its own role
TOKEN_FILE_ENV = "AUTORELIANCE_VAULT_AUTH_FILE"
KAFKA_ENV = "KAFKA_BOOTSTRAP_SERVERS"


def env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} is not set")
    return value


def vault_client() -> hvac.Client:
    token = Path(env(TOKEN_FILE_ENV)).read_text(encoding="ascii").strip()
    if not token:
        raise RuntimeError(f"the Vault token file {os.environ[TOKEN_FILE_ENV]} is empty")
    return hvac.Client(url=env("VAULT_ADDR"), token=token)


def read_kv(client: hvac.Client, path: str) -> dict:
    """Reads a KV v2 secret named as <mount>/<path> (for example kv/platform/redis/broker)."""
    mount, _, secret = path.partition("/")
    if not mount or not secret:
        raise ValueError(f"not a <mount>/<path> Vault path: {path!r}")
    return client.secrets.kv.v2.read_secret_version(path=secret, mount_point=mount, raise_on_deleted_version=True)["data"]["data"]


def broker_url(client: hvac.Client | None = None) -> str:
    """The Redis_Broker connection string, from the one Vault path the process is given (never the cache's)."""
    data = read_kv(client or vault_client(), env(BROKER_PATH_ENV))
    url = data.get("url")
    if not isinstance(url, str) or not url.startswith(("redis://", "rediss://")):
        raise RuntimeError("the broker secret has no redis url")
    return url


@dataclass(frozen=True)
class DbCredential:
    host: str
    port: int
    database: str
    username: str
    password: str


def db_credential(path_env: str, client: hvac.Client | None = None) -> DbCredential:
    d = read_kv(client or vault_client(), env(path_env))
    return DbCredential(d["host"], int(d["port"]), d["database"], d["username"], d["password"])

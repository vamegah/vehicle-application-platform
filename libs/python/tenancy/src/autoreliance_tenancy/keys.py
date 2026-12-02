"""Public Ed25519 keys of the Internal_Principal signer, by JWS kid (<keyName>:<version>).

VaultTransitKeys reads them from the Vault transit key (default transit/keys/internal-principal) through hvac
(ADR-003). The private key never leaves Vault; every key version Vault still holds is accepted, so rotation needs no
service change. Keys are cached: Vault is read at the first lookup and again only when an unknown kid arrives, at most
once per min_refresh seconds. A Vault failure leaves the kid unknown (fail closed).
"""
from __future__ import annotations

import base64
import logging
import re
import threading
import time
from typing import Callable, Protocol

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

LOG = logging.getLogger(__name__)
_NAME = re.compile(r"^[a-z][a-z0-9-]*$")


class KeySource(Protocol):
    def find(self, kid: str) -> Ed25519PublicKey | None: ...


def ed25519(raw: bytes) -> Ed25519PublicKey:
    if len(raw) != 32:
        raise ValueError("an Ed25519 public key has 32 bytes")
    return Ed25519PublicKey.from_public_bytes(raw)


class StaticKeys:
    """A fixed key set (tests, or a component that receives the keys another way)."""

    def __init__(self, keys: dict[str, Ed25519PublicKey]):
        self._keys = dict(keys)

    def find(self, kid: str) -> Ed25519PublicKey | None:
        return self._keys.get(kid)


class VaultTransitKeys:
    def __init__(self, client, mount: str = "transit", key_name: str = "internal-principal", min_refresh: float = 30.0,
                 clock: Callable[[], float] = time.monotonic):
        if not _NAME.match(mount) or not _NAME.match(key_name):
            raise ValueError("invalid transit mount or key name")
        self._client, self._mount, self._name = client, mount, key_name
        self._min_refresh, self._clock = min_refresh, clock
        self._cache: dict[str, Ed25519PublicKey] = {}
        self._last: float | None = None
        self._lock = threading.Lock()

    def find(self, kid: str) -> Ed25519PublicKey | None:
        if not isinstance(kid, str) or not kid.startswith(f"{self._name}:"):
            return None
        key = self._cache.get(kid)
        if key is None and (self._last is None or self._clock() - self._last >= self._min_refresh):
            try:
                self.refresh()
            except Exception as e:  # noqa: BLE001 - fail closed, the kid stays unknown
                LOG.error("cannot read transit key %s/%s: %s", self._mount, self._name, type(e).__name__)
            key = self._cache.get(kid)
        return key

    def refresh(self) -> None:
        with self._lock:
            self._last = self._clock()
            data = self._client.secrets.transit.read_key(name=self._name, mount_point=self._mount)["data"]
            if data.get("type") != "ed25519":
                raise ValueError(f"transit key {self._name} is not ed25519")
            fresh = {f"{self._name}:{version}": ed25519(base64.b64decode(v["public_key"]))
                     for version, v in (data.get("keys") or {}).items() if isinstance(v, dict) and v.get("public_key")}
            self._cache = fresh

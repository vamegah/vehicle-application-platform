"""The layout cache registry, platform/layout-cache-registry.yaml (task 6.15; design "Layout read-back"). A StorageProvider adapter takes
its processId and refuses to build when the registry does not list it, so no process can cache the layout without being read back.
The file's body is JSON (which is also YAML), read with the standard library after its `#` comment lines. Its path comes from
AUTORELIANCE_LAYOUT_CACHE_REGISTRY (the image sets it); in the source tree the repository file is used."""
from __future__ import annotations
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
REGISTRY_ENV = "AUTORELIANCE_LAYOUT_CACHE_REGISTRY"
PROCESS_ID = "data-readiness/storage-adapter"
_PROCESS = re.compile(r"^[a-z][a-z0-9-]*/[a-z][a-z0-9-]*$")
@dataclass(frozen=True)
class RegistryEntry:
    process: str
    base_url: str
    timeout_ms: int
def _default_path() -> Path:
    configured = os.environ.get(REGISTRY_ENV)
    if configured:
        return Path(configured)
    return Path(__file__).resolve().parents[4] / "platform" / "layout-cache-registry.yaml"
def parse(text: str) -> dict[str, RegistryEntry]:
    body = json.loads("\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#")))
    entries: dict[str, RegistryEntry] = {}
    for item in body["caches"]:
        process, base_url, timeout = item["process"], item["baseUrl"], item["timeoutMs"]
        if not _PROCESS.match(process) or process in entries:
            raise ValueError(f"invalid or repeated process id in the layout cache registry: {process!r}")
        if not re.match(r"^http://[a-z0-9.-]+:8081$", base_url):
            raise ValueError(f"{process}: the baseUrl must be the admin-cache port 8081")
        if not isinstance(timeout, int) or isinstance(timeout, bool) or not 0 < timeout <= 2000:
            raise ValueError(f"{process}: timeoutMs must be at most 2000")
        entries[process] = RegistryEntry(process, base_url, timeout)
    return entries
def load(path: Path | None = None) -> dict[str, RegistryEntry]:
    return parse((path or _default_path()).read_text(encoding="utf-8"))
def require_registered(process_id: str, registry: dict[str, RegistryEntry] | None = None) -> None:
    if process_id not in (registry if registry is not None else load()):
        raise RuntimeError(f"process {process_id!r} is not on the layout cache registry; it may not cache the layout")

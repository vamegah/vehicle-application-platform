"""Backend sources of the data-readiness conformance suite (task 7.9d; decided by the user on 2026-12-10). A target supplies the backend,
the two layouts' tenants and buckets, the adapter under test, and the named credentials the checks use; the checks themselves are in
test_storage_conformance.py and are the same for every target.

- `GarageTarget`: Garage as compose runs it, bootstrapped by platform/garage/bootstrap.sh (task 7.9b).
- `load_backend` / `ExternalTarget`: an external backend described by the JSON file named by STORAGE_CONFORMANCE_BACKEND (the same file
  the Java suite reads; docs/storage-conformance.md). The file holds no secret: each credential names the environment variables that hold
  it. Everything is pre-provisioned with the production policies; the suite creates no bucket, key, or policy and deletes what it wrote.
All data is fictional."""
from __future__ import annotations
import json
import re
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Mapping
import boto3
from botocore.exceptions import ClientError
import storage_conformance as sc
from app.data_readiness import storage
from app.data_readiness.storage import LayoutResolver, StorageProvider, StorageSettings
VARIABLE = "STORAGE_CONFORMANCE_BACKEND"
REQUIRED = ("legacy-integration:a", "legacy-integration:b", "legacy-integration:dedicated", "data-readiness:a", "data-readiness:b",
            "data-readiness:dedicated", "negative:data-readiness-over-broad", "negative:tenant-b-over-broad")
_NAME = re.compile(r"^[a-z0-9][a-z0-9.-]{0,62}$")
_ENV = re.compile(r"^[a-z0-9]{2,8}$")
_VARIABLE_NAME = re.compile(r"^[A-Z_][A-Z0-9_]{0,127}$")
@dataclass(frozen=True)
class Scenario:
    layout: str
    a: str
    b: str
    raw_bucket: str
    text_bucket: str
@dataclass
class Target:
    """What the checks use. `credentials` maps a credential name to (access key, secret); `writer_name` and `reader_name` name a tenant's
    legacy-integration and data-readiness credentials."""
    backend: sc.Backend
    suite: str
    evidence: str
    env: str
    settings: StorageSettings
    dedicated: str
    scenarios: dict
    credentials: dict
    writer_name: Callable[[str], str]
    reader_name: Callable[[str], str]
    other_tenant_reader: str
    over_broad_data_readiness: Callable[[], str]
    over_broad_tenant: Callable[[], tuple[str, str]]
    clean_up: bool
    sent: list = field(default_factory=list)
    written: list = field(default_factory=list)
    adapter: StorageProvider | None = None
    def client(self, name: str):
        access_key, secret_key = self.credentials[name]
        return boto3.client("s3", endpoint_url=self.settings.endpoint, region_name=self.settings.region, aws_access_key_id=access_key,
                            aws_secret_access_key=secret_key, config=storage.client_config(self.settings.path_style))
    def build_adapter(self) -> StorageProvider:
        entries = {self.dedicated: {"storage.layout": "dedicated", "storage.layout.reason": "physical-isolation",
                                    "storage.layout.approval-ref": "DEC-2026-12-01-fictional-60",
                                    "storage.layout.approved-at": "2026-12-01"}}
        tenants = sorted({t for s in self.scenarios.values() for t in (s.a, s.b)})
        layouts = LayoutResolver(self.env, tenants, lambda t: (entries.get(t), 1 if t in entries else None))
        def factory(*args, **kwargs):
            c = boto3.client(*args, **kwargs)
            c.meta.events.register("before-send.s3.*", lambda request, **_: self.sent.append(request))
            return c
        self.adapter = StorageProvider(layouts, self.settings, lambda t: self.credentials[self.reader_name(t)], client_factory=factory,
                                       process_id="data-readiness/storage-adapter")
        return self.adapter
    def put(self, tenant: str, bucket: str, key: str, body: bytes) -> None:
        self.client(self.writer_name(tenant)).put_object(Bucket=bucket, Key=key, Body=body)
        self.written.append((tenant, bucket, key))
    def remove_written(self) -> list[str]:
        """Deletes every object the suite wrote; returns the ones that could not be deleted."""
        leftovers = []
        for tenant, bucket, key in self.written:
            try:
                writer = self.client(self.writer_name(tenant))
                writer.delete_object(Bucket=bucket, Key=key)
                try:
                    writer.head_object(Bucket=bucket, Key=key)
                    leftovers.append(f"s3://{bucket}/{key} (still present after the delete)")
                except ClientError as error:
                    if int(error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0) != 404:
                        raise
            except Exception as error:  # noqa: BLE001 - every failure is reported
                leftovers.append(f"s3://{bucket}/{key} ({type(error).__name__})")
        return leftovers
# ------------------------------------------------------------------------------------------------ Garage
def garage_target(garage: sc.ComposeGarage) -> Target:
    env = "dev"
    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    d, other = str(uuid.uuid4()), str(uuid.uuid4())
    raw_d, text_d = f"autoreliance-raw-{env}-{d}", f"autoreliance-text-{env}-{d}"
    garage.create_bucket(raw_d)
    garage.create_bucket(text_d)
    garage.create_key("writer-dedicated")
    garage.allow(raw_d, "writer-dedicated", True, True)
    garage.allow(text_d, "writer-dedicated", True, True)
    garage.create_key("data-readiness-dedicated")
    garage.allow(text_d, "data-readiness-dedicated", True, False)
    scenarios = {sc.SHARED: Scenario(sc.SHARED, a, b, f"autoreliance-raw-{env}", f"autoreliance-text-{env}"),
                 sc.DEDICATED: Scenario(sc.DEDICATED, d, other, raw_d, text_d)}
    def over_broad_data_readiness() -> str:
        garage.create_key("data-readiness-over-broad")
        garage.allow(scenarios[sc.SHARED].raw_bucket, "data-readiness-over-broad", True, False)
        garage.allow(scenarios[sc.SHARED].text_bucket, "data-readiness-over-broad", True, True)
        garage_credentials["data-readiness-over-broad"] = garage.keys["data-readiness-over-broad"]
        return "data-readiness-over-broad"
    def over_broad_tenant() -> tuple[str, str]:
        garage.create_key("tenant-b-over-broad")
        garage.allow(text_d, "tenant-b-over-broad", True, False)
        garage_credentials["tenant-b-over-broad"] = garage.keys["tenant-b-over-broad"]
        return sc.DEDICATED, "tenant-b-over-broad"
    garage_credentials = garage.keys
    return Target(backend=sc.GARAGE, suite="python-garage", evidence="conformance on a development or CI backend; not production evidence",
                  env=env, settings=StorageSettings(garage.url, "garage", True), dedicated=d, scenarios=scenarios,
                  credentials=garage_credentials,
                  writer_name=lambda t: "writer-dedicated" if t == d else "legacy-integration",
                  reader_name=lambda t: "data-readiness-dedicated" if t == d else "data-readiness",
                  other_tenant_reader="data-readiness", over_broad_data_readiness=over_broad_data_readiness,
                  over_broad_tenant=over_broad_tenant, clean_up=False)
# ------------------------------------------------------------------------------------------------ external backend file
def load_backend(path: Path, environ: Mapping[str, str]) -> dict:
    """Loads and validates the backend file (the rules of the Java ExternalBackend); raises ValueError listing every problem."""
    root = json.loads(Path(path).read_text(encoding="utf-8"))
    problems: list[str] = []
    def text(name: str) -> str | None:
        value = root.get(name)
        if not isinstance(value, str) or not value.strip():
            problems.append(f"{name}: required")
            return None
        return value
    def flag(name: str, default: bool) -> bool:
        value = root.get(name, default)
        if not isinstance(value, bool):
            problems.append(f"{name}: true or false")
            return default
        return value
    name = text("name")
    if name and not _NAME.match(name):
        problems.append("name: 1 to 63 lowercase letters, digits, dots, or hyphens")
    production, smoke = flag("production", False), flag("smokeTest", False)
    endpoint, region, env = text("endpoint"), text("region"), text("env")
    path_style, prefix_policies = flag("pathStyle", True), flag("prefixPolicies", False)
    if "prefixPolicies" not in root:
        problems.append("prefixPolicies: required (the backend's declared capability)")
    if env and not _ENV.match(env):
        problems.append("env: 2 to 8 lowercase letters or digits")
    if endpoint:
        if not endpoint.startswith(("http://", "https://")):
            problems.append("endpoint: an http or https URI")
        elif production and not endpoint.startswith("https://"):
            problems.append("endpoint: a backend declared production is reached over https")
    tenants = root.get("tenants") if isinstance(root.get("tenants"), dict) else {}
    ids = {}
    for slot in ("a", "b", "dedicated"):
        value = tenants.get(slot)
        try:
            assert isinstance(value, str) and str(uuid.UUID(value)) == value
            ids[slot] = value
        except (AssertionError, ValueError):
            problems.append(f"tenants.{slot}: a lowercase UUID")
    if len(ids) == 3 and len(set(ids.values())) != 3:
        problems.append("tenants: a, b, and dedicated are three different tenants")
    creds_in = root.get("credentials") if isinstance(root.get("credentials"), dict) else {}
    for key in creds_in:
        if key not in REQUIRED:
            problems.append(f"credentials.{key}: not a credential of the suite")
    credentials = {}
    for key in REQUIRED:
        entry = creds_in.get(key)
        if not isinstance(entry, dict):
            problems.append(f"credentials.{key}: missing")
            continue
        extra = set(entry) - {"accessKeyIdEnv", "secretAccessKeyEnv"}
        if extra:
            problems.append(f"credentials.{key}.{sorted(extra)[0]}: only accessKeyIdEnv and secretAccessKeyEnv are allowed; "
                            "a secret is never written into the file")
            continue
        names = (entry.get("accessKeyIdEnv"), entry.get("secretAccessKeyEnv"))
        if not all(isinstance(n, str) and _VARIABLE_NAME.match(n) for n in names):
            problems.append(f"credentials.{key}: accessKeyIdEnv and secretAccessKeyEnv are names of environment variables (A-Z, 0-9, _)")
            continue
        values = (environ.get(names[0]), environ.get(names[1]))
        if not all(v and v.strip() for v in values):
            problems.append(f"credentials.{key}: the environment variables {names[0]} and {names[1]} are not both set")
            continue
        credentials[key] = values
    if problems:
        raise ValueError(f"the backend file {Path(path).name} is not usable: " + "; ".join(problems))
    return {"name": name, "production": production, "smokeTest": smoke, "endpoint": endpoint, "region": region, "pathStyle": path_style,
            "prefixPolicies": prefix_policies, "env": env, "tenants": ids, "credentials": credentials}
def external_target(config: dict) -> Target:
    env, t = config["env"], config["tenants"]
    a, b, d = t["a"], t["b"], t["dedicated"]
    slot = {a: "a", b: "b", d: "dedicated"}
    scenarios = {sc.SHARED: Scenario(sc.SHARED, a, b, f"autoreliance-raw-{env}", f"autoreliance-text-{env}"),
                 sc.DEDICATED: Scenario(sc.DEDICATED, d, b, f"autoreliance-raw-{env}-{d}", f"autoreliance-text-{env}-{d}")}
    evidence = (sc.SMOKE_TEST if config["smokeTest"] else f"conformance on the external backend {config['name']}"
                + (" (the production backend type)" if config["production"] else ""))
    return Target(backend=sc.Backend(config["name"], config["prefixPolicies"]), suite=f"python-{config['name']}", evidence=evidence, env=env,
                  settings=StorageSettings(config["endpoint"], config["region"], config["pathStyle"]), dedicated=d, scenarios=scenarios,
                  credentials=dict(config["credentials"]), writer_name=lambda x: f"legacy-integration:{slot[x]}",
                  reader_name=lambda x: f"data-readiness:{slot[x]}", other_tenant_reader="data-readiness:b",
                  over_broad_data_readiness=lambda: "negative:data-readiness-over-broad",
                  over_broad_tenant=lambda: (sc.SHARED, "negative:tenant-b-over-broad"), clean_up=True)

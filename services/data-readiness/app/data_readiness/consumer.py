"""The data-readiness Kafka consumer process (tasks 6.12b and 6.13b): `python -m app.data_readiness.consumer`.
It runs five consumer groups through the inbox consumer base (task 4.3), each with its own Kafka consumer, dead-letter producer, database
connections and polling thread, so a failing or slow topic never holds up another:
  data-readiness-document             document.text.extracted            (document_consumer.py, with the read-only storage adapter)
  data-readiness-erp-masterdata       erp.masterdata.changed             (source_erp_masterdata.py)
  data-readiness-erp-purchaseorder    erp.purchaseorder.updated          (source_erp_purchaseorder.py)
  data-readiness-mes-workorder        mes.workorder.reported             (source_mes_workorder.py)
  data-readiness-mes-quality          mes.quality.inspection.recorded    (source_mes_quality.py)
Each group dead-letters to dlt.<group>. It is the one data-readiness process that holds the storage layout cache, so it also serves
GET /admin/v1/layout-cache/{tenantId} on the internal management port admin-cache (8081, admin_cache.py, task 6.15), by an app of
its own that serves nothing else. The process also serves the internal health probe on port 8000 (the same route as the API, so the
compose health check and the Kubernetes probes are the same). It publishes nothing itself: the identity and audit events it writes go to the
outbox, and the worker's relay publishes them.
At start-up it reads, once, from Vault: the layout of every authorized tenant (the layout cache of ADR-021: no refresh, no TTL),
`kv/platform/storage/settings`, and the Vault paths the database credential and the identity keys come from. It reads the tenant's own
read-only storage credential at the tenant's first object read and keeps the client. The consumer never calls `legacy-integration` and never
reads its schema. A polling thread that fails ends the process. Configuration, all from the environment:
  KAFKA_BOOTSTRAP_SERVERS, VAULT_ADDR, AUTORELIANCE_VAULT_AUTH_FILE, AUTORELIANCE_DB_VAULT_PATH (as the API),
  AUTORELIANCE_ENV (the bucket environment name, 2 to 8 lowercase letters or digits),
  AUTORELIANCE_AUTHORIZED_TENANTS (tenant ids, separated by spaces or commas)."""
from __future__ import annotations
import logging
import os
import threading
import time
import uuid
from typing import Callable
import psycopg
from autoreliance_events.inbox import DeliveryError, Handler, InboxConsumer, Settings, consumer_config
from autoreliance_events.outbox import producer_config
from confluent_kafka import Consumer, Producer
from . import config, layout_registry, document_consumer, source_erp_masterdata, source_erp_purchaseorder, source_mes_quality, source_mes_workorder
from .document_consumer import DocumentTextHandler
from .identity_keys import VaultIdentityKeys
from .resolver import EntityResolver
from .source_handler import SourceHandler
from .storage import LayoutResolver, StorageProvider, credential_from_vault, load_settings
LOG = logging.getLogger(__name__)
ENV_NAME = "AUTORELIANCE_ENV"
TENANTS_ENV = "AUTORELIANCE_AUTHORIZED_TENANTS"
SOURCE_TOPICS = tuple(m.SPEC for m in (source_erp_masterdata, source_erp_purchaseorder, source_mes_workorder, source_mes_quality))
GROUPS = (document_consumer.GROUP, *(spec.group for spec in SOURCE_TOPICS))
def parse_tenants(value: str) -> frozenset[str]:
    """The authorized tenants: canonical lowercase UUIDs separated by spaces or commas; at least one."""
    tenants = {str(uuid.UUID(part)) for part in value.replace(",", " ").split()}
    if not tenants:
        raise RuntimeError(f"{TENANTS_ENV} names no tenant")
    return frozenset(tenants)
def log_metric(name: str, topic: str) -> None:
    """The source-ordering metrics (source_version_mixed, source_version_conflict). source_state.decide also logs them; the Prometheus
    export comes with the observability wiring of data-readiness."""
    LOG.info("metric %s topic=%s", name, topic)
def build_group(bootstrap: str, settings: Settings, connect: Callable[[], psycopg.Connection], tenants: frozenset[str],
                handler: Handler) -> InboxConsumer:
    """One group: its own Kafka consumer and dead-letter producer, subscribed to its topic."""
    group = settings.consumer_group
    consumer = InboxConsumer(connect, settings, lambda: tenants, Consumer(consumer_config(bootstrap, group, group)),
                             Producer(producer_config(bootstrap, f"{group}-dlt")), handler)
    consumer.subscribe()
    return consumer
def build() -> tuple[dict[str, InboxConsumer], object]:
    bootstrap = config.env(config.KAFKA_ENV)
    tenants = parse_tenants(config.env(TENANTS_ENV))
    vault = config.vault_client()
    layouts = LayoutResolver.from_vault(vault, config.env(ENV_NAME), tenants)
    provider = StorageProvider(layouts, load_settings(vault), credential_from_vault(vault), process_id=layout_registry.PROCESS_ID)
    resolver = EntityResolver(VaultIdentityKeys())
    credential = config.db_credential(config.DB_PATH_ENV, vault)
    if credential.username != document_consumer.SCHEMA:
        raise RuntimeError("the consumer connects to PostgreSQL as the data_readiness role only")
    def connect() -> psycopg.Connection:
        return psycopg.connect(host=credential.host, port=credential.port, dbname=credential.database, user=credential.username,
                               password=credential.password)
    groups = {document_consumer.GROUP: build_group(bootstrap, document_consumer.inbox_settings(), connect, tenants,
                                                   DocumentTextHandler(layouts, provider, resolver))}
    for spec in SOURCE_TOPICS:
        groups[spec.group] = build_group(bootstrap, spec.inbox_settings(), connect, tenants, SourceHandler(spec, resolver, log_metric))
    for tenant in sorted(tenants):
        LOG.info("tenant %s: storage layout %s", tenant, _describe(layouts, tenant))
    from contextlib import contextmanager
    from autoreliance_tenancy import PrincipalVerifier
    from autoreliance_tenancy.db import TenantDb
    from .admin_cache import AuditWriter, create_admin_app
    from .runtime import LazyKeys
    @contextmanager
    def connection():
        conn = connect()
        try:
            yield conn
        finally:
            conn.close()
    admin = create_admin_app(layouts, provider.process_id, AuditWriter(TenantDb(connection)), PrincipalVerifier(LazyKeys()))
    return groups, admin
def _describe(layouts: LayoutResolver, tenant: str) -> str:
    try:
        layout = layouts.layout(tenant)
    except Exception as refused:  # noqa: BLE001 - a refused tenant is reported, and its events are dead-lettered
        return f"refused ({refused})"
    return f"{layout.layout} (vault version {layout.version})"
def poll_forever(consumer: InboxConsumer, stop: threading.Event) -> None:
    while not stop.is_set():
        try:
            consumer.poll_once(1.0)
        except DeliveryError as error:  # the record is redelivered; wait before trying again
            LOG.error("record not delivered, retrying: %s", error)
            stop.wait(2.0)
def start_threads(consumers: dict[str, InboxConsumer], stop: threading.Event, on_failure: Callable[[], None]) -> list[threading.Thread]:
    """One daemon thread per group. A thread that fails calls on_failure (the process exits) instead of leaving a healthy-looking process."""
    def run(group: str, consumer: InboxConsumer) -> None:
        try:
            poll_forever(consumer, stop)
        except Exception:  # noqa: BLE001
            LOG.exception("the consumer loop of group %s failed", group)
            time.sleep(0.1)
            on_failure()
    threads = [threading.Thread(target=run, args=(group, consumer), name=group, daemon=True) for group, consumer in consumers.items()]
    for thread in threads:
        thread.start()
    return threads
def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    consumers, admin = build()
    stop = threading.Event()
    start_threads(consumers, stop, lambda: os._exit(1))
    import uvicorn
    from .admin_cache import PORT
    admin_server = uvicorn.Server(uvicorn.Config(admin, host="0.0.0.0", port=PORT, log_level="info"))  # noqa: S104
    admin_server.install_signal_handlers = lambda: None  # the main server owns the signals
    def serve_admin() -> None:
        try:
            admin_server.run()
        finally:
            if not stop.is_set():  # the admin port must not disappear while the process looks healthy
                LOG.error("the admin-cache server stopped")
                os._exit(1)
    threading.Thread(target=serve_admin, name="admin-cache", daemon=True).start()
    from .main import app
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")  # noqa: S104 - the container's own port
    stop.set()
if __name__ == "__main__":
    main()

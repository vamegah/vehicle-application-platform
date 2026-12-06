"""The data-readiness Kafka consumer process (task 6.12b): `python -m app.data_readiness.consumer`.
It consumes `document.text.extracted` in group `data-readiness-document` through the inbox consumer base (task 4.3) and the
handler of document_consumer.py, and serves the internal health probe on port 8000 (the same route as the API, so the compose
health check and the Kubernetes probes are the same). It publishes nothing itself: the identity and audit events it writes
go to the outbox, and the worker's relay publishes them.
At start-up it reads, once, from Vault: the layout of every authorized tenant (the layout cache of ADR-021: no refresh, no
TTL), `kv/platform/storage/settings`, and the Vault paths the database credential and the identity keys come from. It reads
the tenant's own read-only storage credential at the tenant's first object read and keeps the client. The consumer never
calls `legacy-integration` and never reads its schema. Configuration, all from the environment:
  KAFKA_BOOTSTRAP_SERVERS, VAULT_ADDR, AUTORELIANCE_VAULT_AUTH_FILE, AUTORELIANCE_DB_VAULT_PATH (as the API),
  AUTORELIANCE_ENV (the bucket environment name, 2 to 8 lowercase letters or digits),
  AUTORELIANCE_AUTHORIZED_TENANTS (tenant ids, separated by spaces or commas)."""
from __future__ import annotations
import logging
import os
import threading
import time
import uuid
import psycopg
from autoreliance_events.inbox import DeliveryError, InboxConsumer, consumer_config
from autoreliance_events.outbox import producer_config
from confluent_kafka import Consumer, Producer
from . import config
from .document_consumer import GROUP, SCHEMA, DocumentTextHandler, inbox_settings
from .identity_keys import VaultIdentityKeys
from .resolver import EntityResolver
from .storage import LayoutResolver, StorageProvider, credential_from_vault, load_settings
LOG = logging.getLogger(__name__)
ENV_NAME = "AUTORELIANCE_ENV"
TENANTS_ENV = "AUTORELIANCE_AUTHORIZED_TENANTS"
def parse_tenants(value: str) -> frozenset[str]:
    """The authorized tenants: canonical lowercase UUIDs separated by spaces or commas; at least one."""
    tenants = {str(uuid.UUID(part)) for part in value.replace(",", " ").split()}
    if not tenants:
        raise RuntimeError(f"{TENANTS_ENV} names no tenant")
    return frozenset(tenants)
def build() -> InboxConsumer:
    bootstrap = config.env(config.KAFKA_ENV)
    tenants = parse_tenants(config.env(TENANTS_ENV))
    vault = config.vault_client()
    layouts = LayoutResolver.from_vault(vault, config.env(ENV_NAME), tenants)
    provider = StorageProvider(layouts, load_settings(vault), credential_from_vault(vault))
    handler = DocumentTextHandler(layouts, provider, EntityResolver(VaultIdentityKeys()))
    credential = config.db_credential(config.DB_PATH_ENV, vault)
    if credential.username != SCHEMA:
        raise RuntimeError("the consumer connects to PostgreSQL as the data_readiness role only")
    def connect() -> psycopg.Connection:
        return psycopg.connect(host=credential.host, port=credential.port, dbname=credential.database, user=credential.username,
                               password=credential.password)
    consumer = InboxConsumer(connect, inbox_settings(), lambda: tenants, Consumer(consumer_config(bootstrap, GROUP, "data-readiness-document")),
                             Producer(producer_config(bootstrap, "data-readiness-document-dlt")), handler)
    consumer.subscribe()
    for tenant in sorted(tenants):
        LOG.info("tenant %s: storage layout %s", tenant, _describe(layouts, tenant))
    return consumer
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
def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    consumer = build()
    stop = threading.Event()
    def run() -> None:
        try:
            poll_forever(consumer, stop)
        except Exception:  # noqa: BLE001 - a dead poll loop must fail the process, not leave a healthy-looking one
            LOG.exception("the consumer loop failed")
            time.sleep(0.1)
            os._exit(1)
    threading.Thread(target=run, name="document-consumer", daemon=True).start()
    import uvicorn
    from .main import app
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")  # noqa: S104 - the container's own port
    stop.set()
if __name__ == "__main__":
    main()

"""data-readiness Celery tasks (task 6.1). The outbox relay publishes pending data_readiness.outbox rows at least once
(autoreliance_events.outbox, task 4.2) as the data_readiness_relay role, whose credential comes from Vault; the Kafka
producer is idempotent. Resources are created once per worker process and reused."""
from __future__ import annotations

import logging
from functools import lru_cache

import psycopg
from celery import shared_task
from confluent_kafka import Producer

from autoreliance_events.outbox import OutboxRelay, producer_config

from . import config
from . import pipeline, runtime
from .celery_app import NORMALIZE_TASK, OUTBOX_RELAY_TASK

LOG = logging.getLogger(__name__)
SCHEMA = "data_readiness"


@lru_cache(maxsize=1)
def relay() -> OutboxRelay:
    credential = config.db_credential(config.RELAY_DB_PATH_ENV)
    if credential.username != f"{SCHEMA}_relay":
        raise RuntimeError("the outbox relay connects as the data_readiness_relay role only")

    def connect() -> psycopg.Connection:
        return psycopg.connect(host=credential.host, port=credential.port, dbname=credential.database,
                               user=credential.username, password=credential.password)

    producer = Producer(producer_config(config.env(config.KAFKA_ENV), "data-readiness-outbox-relay"))
    return OutboxRelay(connect, SCHEMA, producer, batch_size=100, send_timeout=30.0)


MAX_RETRIES = 3
@shared_task(name=NORMALIZE_TASK, bind=True, ignore_result=True, max_retries=MAX_RETRIES)
def normalize_ingestion(self, tenant_id: str, ingestion_id: str) -> str | None:
    """Normalize the raw records of one ingestion (task 6.7a). A failure is retried with a growing delay; after the last
    retry the ingestion is marked failed. Raw records already normalized keep their outcome, so a retry resumes."""
    resources = runtime.default()
    try:
        return pipeline.process(resources.tenant_db, resources.resolver, resources.keys, tenant_id, ingestion_id)
    except Exception as error:  # noqa: BLE001 - any failure is retried, then recorded on the ingestion
        if self.request.retries >= MAX_RETRIES:
            LOG.error("ingestion %s failed after %s retries: %s", ingestion_id, MAX_RETRIES, type(error).__name__)
            resources.tenant_db.in_tenant_transaction(tenant_id, lambda conn: pipeline.fail(conn, ingestion_id))
            raise
        raise self.retry(exc=error, countdown=5 * 2 ** self.request.retries)
@shared_task(name=OUTBOX_RELAY_TASK, ignore_result=True)
def outbox_relay() -> dict:
    result = relay().publish_pending()
    if result.failed:
        LOG.warning("outbox relay: %s published, %s failed (kept pending)", result.published, result.failed)
    return {"published": result.published, "failed": result.failed}

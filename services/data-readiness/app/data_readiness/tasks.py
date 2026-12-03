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
from .celery_app import OUTBOX_RELAY_TASK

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


@shared_task(name=OUTBOX_RELAY_TASK, ignore_result=True)
def outbox_relay() -> dict:
    result = relay().publish_pending()
    if result.failed:
        LOG.warning("outbox relay: %s published, %s failed (kept pending)", result.published, result.failed)
    return {"published": result.published, "failed": result.failed}

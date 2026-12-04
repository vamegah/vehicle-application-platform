"""The data-readiness Celery application (task 6.1, ADR-009). Background jobs run on the Redis_Broker (noeviction); task
state is not a system of record, so there is no result backend. Exactly one beat process enqueues the periodic tasks,
in its own workload: the worker entrypoint never embeds beat and the API never starts either. The beat schedule holds
only data-readiness cadence tasks; nothing polls a connector (connectors live in legacy-integration)."""
from __future__ import annotations

from celery import Celery

TASK_PREFIX = "data_readiness."
OUTBOX_RELAY_TASK = "data_readiness.outbox_relay"
SWEEP_TASK = "data_readiness.sweep_ingestions"  # task 6.7b: the beat sweep of ingestions that stopped making progress
NORMALIZE_TASK = "data_readiness.normalize_ingestion"  # task 6.7a: the API enqueues it, a worker runs it
# The ingest-and-transform cadence task joins with the task that implements it (decided by the user on 2026-12-02).
BEAT_SCHEDULE = {
    "outbox-relay": {"task": OUTBOX_RELAY_TASK, "schedule": 2.0, "options": {"expires": 10}},
    "ingestion-sweep": {"task": SWEEP_TASK, "schedule": 60.0, "options": {"expires": 50}},
}


def create_celery(broker_url: str) -> Celery:
    if not broker_url.startswith(("redis://", "rediss://")):
        raise ValueError("the broker is the Redis_Broker")
    app = Celery("data_readiness", include=["app.data_readiness.tasks"])
    app.conf.update(
        broker_url=broker_url,
        result_backend=None,
        task_ignore_result=True,
        task_store_errors_even_if_ignored=False,
        broker_connection_retry_on_startup=True,
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        task_default_queue="data-readiness",
        timezone="UTC",
        enable_utc=True,
        beat_schedule=BEAT_SCHEDULE,
    )
    return app

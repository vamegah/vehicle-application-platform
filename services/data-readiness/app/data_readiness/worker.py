"""Celery entrypoint module of the worker and beat workloads (task 6.1):

    celery -A app.data_readiness.worker worker --loglevel=INFO        # worker replicas, never with -B
    celery -A app.data_readiness.worker beat --schedule=/tmp/...      # exactly one beat process

Importing this module reads the broker connection string from Vault; the API process never imports it."""
from __future__ import annotations

from .celery_app import create_celery
from .config import broker_url

app = create_celery(broker_url())

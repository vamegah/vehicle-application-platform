"""Task 6.1 tests of the Celery configuration and entrypoints (ADR-009): the broker connection string comes from the one
Vault path given to the process and no cache connection string is configured; there is no result backend; the worker
and API entrypoints never start beat and the beat entrypoint starts only beat; the beat schedule lists only
data-readiness cadence tasks and nothing polls a connector; the outbox relay task runs the shared relay as the relay
role. No broker or Vault is needed (the compose smoke test checks the running worker and the Vault token)."""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

import pytest

from autoreliance_events.outbox import Result
from app.data_readiness import celery_app, config, tasks
from app.data_readiness.celery_app import BEAT_SCHEDULE, NORMALIZE_TASK, OUTBOX_RELAY_TASK, SWEEP_TASK, create_celery

SERVICE = Path(__file__).resolve().parents[1]
REPO = SERVICE.parents[1]
BROKER = "redis://redis:6379/0"  # no credential: committed files never hold one (task 1.7 scan)


class FakeKv:
    def __init__(self, secrets: dict):
        self.secrets, self.reads = secrets, []

    def read_secret_version(self, path, mount_point, raise_on_deleted_version):
        self.reads.append(f"{mount_point}/{path}")
        return {"data": {"data": self.secrets[f"{mount_point}/{path}"]}}


class FakeVault:
    def __init__(self, secrets: dict):
        self.kv = FakeKv(secrets)
        self.secrets = type("S", (), {"kv": type("K", (), {"v2": self.kv})()})()


# ---------------------------------------------------------------------- broker and result backend

def test_the_celery_app_uses_the_broker_and_no_result_backend():
    app = create_celery(BROKER)
    assert app.conf.broker_url == BROKER
    assert app.conf.result_backend is None
    assert app.conf.task_ignore_result is True
    redis_settings = {k for k, v in app.conf.items() if isinstance(v, str) and v.startswith(("redis://", "rediss://"))}
    assert redis_settings == {"broker_url"}, "no cache or result connection string"
    with pytest.raises(ValueError):
        create_celery("amqp://guest@rabbit//")


def test_the_broker_url_is_read_from_the_one_broker_vault_path(monkeypatch):
    monkeypatch.setenv(config.BROKER_PATH_ENV, "kv/platform/redis/broker")
    vault = FakeVault({"kv/platform/redis/broker": {"url": BROKER}, "kv/platform/redis/cache": {"url": "redis://cache"}})
    assert config.broker_url(vault) == BROKER
    assert vault.kv.reads == ["kv/platform/redis/broker"]
    bad = FakeVault({"kv/platform/redis/broker": {"url": "http://not-redis"}})
    with pytest.raises(RuntimeError):
        config.broker_url(bad)


def test_no_data_readiness_code_names_the_cache():
    for path in (SERVICE / "app").rglob("*.py"):
        assert "redis/cache" not in path.read_text(encoding="utf-8"), path


# ---------------------------------------------------------------------- beat schedule

def test_the_beat_schedule_lists_only_data_readiness_cadence_tasks():
    scheduled = {entry["task"] for entry in BEAT_SCHEDULE.values()}
    assert scheduled == {OUTBOX_RELAY_TASK, SWEEP_TASK}  # task 6.7b added the ingestion sweep
    assert all(name.startswith(celery_app.TASK_PREFIX) for name in scheduled)
    assert not any(re.search(r"(?i)connector|poll|legacy", name) for name in list(BEAT_SCHEDULE) + list(scheduled))
    app = create_celery(BROKER)
    app.loader.import_default_modules()
    assert scheduled <= set(app.tasks), "every scheduled task is registered"
    # Task 6.7a: the API enqueues the normalization task on demand; only the outbox relay is scheduled.
    assert {t for t in app.tasks if not t.startswith("celery.")} == {OUTBOX_RELAY_TASK, SWEEP_TASK, NORMALIZE_TASK}


# ---------------------------------------------------------------------- entrypoints

def commands(path: Path) -> list[list[str]]:
    """The `command:` lists of a manifest (block-sequence form, as the Kustomize base writes them), without a YAML library."""
    out, current, indent = [], None, 0
    for line in path.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^(\s*)command:\s*$", line)
        if m:
            current, indent = [], len(m.group(1))
            out.append(current)
            continue
        if current is not None:
            item = re.match(r"^(\s*)- (.+)$", line)
            if item and len(item.group(1)) >= indent:
                current.append(item.group(2).strip().strip('"'))
                continue
            current = None
    return out


def test_the_worker_and_api_entrypoints_never_start_beat_and_beat_starts_only_beat():
    base = REPO / "platform" / "k8s" / "base" / "data-platform"
    worker = commands(base / "data-readiness-worker.yaml")
    beat = commands(base / "data-readiness-beat.yaml")
    assert worker == [["celery", "-A", "app.data_readiness.worker", "worker", "--loglevel=INFO"]]
    assert all("-B" not in c and "--beat" not in c and "beat" not in c for c in worker)
    assert len(beat) == 1 and beat[0][:4] == ["celery", "-A", "app.data_readiness.worker", "beat"] and "worker" not in beat[0]
    api = [c for f in base.glob("data-readiness*.yaml") for c in commands(f) if "uvicorn" in " ".join(c) or not c]
    assert all("celery" not in " ".join(c) for c in api)
    dockerfile = (REPO / "platform/deployables/data-platform/Dockerfile.data-readiness").read_text(encoding="utf-8")
    assert re.search(r'(?m)^CMD \["uvicorn", "app.data_readiness.main:app"', dockerfile)


def test_the_api_process_does_not_import_celery_at_start():
    # Task 6.7a: Celery is imported on the first enqueue only; the API never starts a worker or beat (ADR-009).
    code = "import sys, app.data_readiness.main; print(any(m == 'celery' or m.startswith('celery.') for m in sys.modules))"
    out = subprocess.run([sys.executable, "-c", code], cwd=SERVICE, capture_output=True, text=True, check=True).stdout.strip()
    assert out == "False"


# ---------------------------------------------------------------------- outbox relay task

def test_the_outbox_relay_task_runs_the_shared_relay(monkeypatch):
    calls = []

    class FakeRelay:
        def publish_pending(self):
            calls.append(1)
            return Result(published=3, failed=1)

    monkeypatch.setattr(tasks, "relay", lambda: FakeRelay())
    assert tasks.outbox_relay.run() == {"published": 3, "failed": 1}
    assert calls == [1]


def test_the_relay_connects_only_as_the_relay_role(monkeypatch):
    tasks.relay.cache_clear()
    monkeypatch.setattr(config, "db_credential", lambda path_env: config.DbCredential("postgres", 5432, "autoreliance", "data_readiness", "x"))
    monkeypatch.setenv(config.KAFKA_ENV, "kafka:9092")
    with pytest.raises(RuntimeError, match="data_readiness_relay"):
        tasks.relay()
    tasks.relay.cache_clear()

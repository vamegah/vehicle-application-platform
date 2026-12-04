"""Task 6.7b tests of the beat sweep of stuck ingestions (migration 0007) on PostgreSQL (Testcontainers; fixtures of
test_migrations): which ingestions count as stuck, the cap and the order, the least-privilege read of the
data_readiness_relay role across tenants, the trigger behind updated_at, and the Celery task. No broker is involved.
All data is fictional. Needs Docker."""
from __future__ import annotations
import time
import psycopg
import pytest
from app.data_readiness import pipeline, tasks
from app.data_readiness.ingest_schema import Batch
from ingest_support import TENANT_A, TENANT_B, runtime, token, vehicle
from test_migrations import SCHEMA, connect, database, migrated  # noqa: F401 (fixtures)
@pytest.fixture(scope="module")
def rt(migrated):
    return runtime(migrated)
@pytest.fixture(scope="module")
def relay(migrated):
    def open_connection() -> psycopg.Connection:
        return psycopg.connect(host=migrated["host"], port=migrated["port"], dbname="autoreliance", user="data_readiness_relay",
                               password=migrated["credentials"]["data_readiness_relay"])
    return open_connection
@pytest.fixture(autouse=True)
def quiet(rt):
    """Every test starts with no open ingestion: finish whatever an earlier test left behind."""
    for tenant in (TENANT_A, TENANT_B):
        rt.tenant_db.in_tenant_transaction(tenant, lambda conn: conn.execute(
            f"UPDATE {SCHEMA}.ingestion SET status = 'failed', completed_at = now() WHERE status IN ('accepted', 'processing')"))
def submit(rt, tenant=TENANT_A, records=None) -> str:
    view, _ = rt.tenant_db.in_tenant_transaction(tenant, lambda conn: pipeline.submit(
        conn, rt.keys, tenant, "erp", Batch(f"FICT-SWEEP-{token()}", records or [vehicle()])))
    return view["ingestionId"]
def stuck(relay, accepted_after=0.0, processing_after=0.0, limit=100):
    with relay() as conn:
        return pipeline.stuck_ingestions(conn, limit, accepted_after, processing_after)
def backdate(rt, tenant, ingestion, seconds: float) -> None:
    """Pretend the ingestion stopped `seconds` ago: the table owner switches its updated_at trigger off for the statement."""
    def work(conn):
        conn.execute(f"ALTER TABLE {SCHEMA}.ingestion DISABLE TRIGGER ingestion_touch")
        conn.execute(f"UPDATE {SCHEMA}.ingestion SET updated_at = now() - make_interval(secs => %s) WHERE id = %s", (seconds, ingestion))
        conn.execute(f"ALTER TABLE {SCHEMA}.ingestion ENABLE TRIGGER ingestion_touch")
    rt.tenant_db.in_tenant_transaction(tenant, work)
# ---------------------------------------------------------------------------------------------- what is stuck
def test_only_accepted_and_processing_ingestions_without_progress_are_stuck(rt, relay):
    waiting, working, done, failed = submit(rt), submit(rt), submit(rt, records=["x"]), submit(rt)
    rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.start(conn, working))
    rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.fail(conn, failed))
    assert rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.get_ingestion(conn, done))["status"] == "completed"
    assert {i for _, i in stuck(relay)} == {waiting, working}, "completed and failed ingestions are never swept"
    assert stuck(relay, accepted_after=60, processing_after=600) == [], "fresh ones are left to their worker"
    assert {i for _, i in stuck(relay, accepted_after=0, processing_after=600)} == {waiting}
    assert {i for _, i in stuck(relay, accepted_after=60, processing_after=0)} == {working}
def test_the_waiting_times_apply_to_the_last_progress(rt, relay):
    one, two = submit(rt), submit(rt)
    backdate(rt, TENANT_A, one, 120)
    assert {i for _, i in stuck(relay, accepted_after=60, processing_after=600)} == {one}
    rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.start(conn, one))
    assert stuck(relay, accepted_after=60, processing_after=600) == [], "any update is progress, and starting is one"
    backdate(rt, TENANT_A, one, 900)
    assert {i for _, i in stuck(relay, accepted_after=60, processing_after=600)} == {one}
    assert two not in {i for _, i in stuck(relay, accepted_after=60, processing_after=600)}
def test_the_oldest_stuck_ingestions_come_first_and_the_cap_applies(rt, relay):
    ids = [submit(rt) for _ in range(4)]
    for age, ingestion in zip((400, 100, 300, 200), ids):
        backdate(rt, TENANT_A, ingestion, age)
    assert [i for _, i in stuck(relay, limit=3)] == [ids[0], ids[2], ids[3]]
def test_the_sweep_sees_the_open_ingestions_of_every_tenant(rt, relay):
    a, b = submit(rt, TENANT_A), submit(rt, TENANT_B)
    assert set(stuck(relay)) == {(TENANT_A, a), (TENANT_B, b)}
# ---------------------------------------------------------------------------------------------- the sweep resumes work
def test_the_sweep_re_enqueues_and_a_worker_finishes_the_ingestions(rt, relay):
    ids = {TENANT_A: submit(rt, TENANT_A, [vehicle(), vehicle()]), TENANT_B: submit(rt, TENANT_B)}
    crashed = submit(rt, TENANT_A, [vehicle(), vehicle(), vehicle()])
    pending = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.pending_raw_ids(conn, crashed))
    rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.start(conn, crashed))
    rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.normalize_one(conn, rt.resolver, rt.keys, TENANT_A, pending[0]))
    enqueued = []
    count = tasks.sweep(relay, lambda tenant, ingestion: enqueued.append((tenant, ingestion)), accepted_after=0, processing_after=0)
    assert count == 3 and set(enqueued) == {(TENANT_A, ids[TENANT_A]), (TENANT_B, ids[TENANT_B]), (TENANT_A, crashed)}
    for tenant, ingestion in enqueued:
        assert pipeline.process(rt.tenant_db, rt.resolver, rt.keys, tenant, ingestion) == "completed"
    done = rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.get_ingestion(conn, crashed))
    assert done["counts"] == {"received": 3, "accepted": 3, "rejected": 0, "ambiguous": 0, "duplicate": 0}
    assert tasks.sweep(relay, lambda tenant, ingestion: enqueued.append("again"), accepted_after=0, processing_after=0) == 0
def test_the_celery_task_enqueues_stuck_ingestions_with_an_expiry(rt, relay, monkeypatch):
    waiting = submit(rt)
    backdate(rt, TENANT_A, waiting, 3600)
    sent = []
    monkeypatch.setattr(tasks, "sweep_connection", lambda: relay)
    monkeypatch.setattr(tasks.normalize_ingestion, "apply_async", lambda **kwargs: sent.append(kwargs))
    assert tasks.sweep_ingestions.apply(throw=True).result == {"enqueued": 1}
    assert sent == [{"args": [TENANT_A, waiting], "expires": tasks.ENQUEUE_EXPIRES}]
    monkeypatch.setattr(tasks.normalize_ingestion, "apply_async", lambda **kwargs: pytest.fail("nothing is stuck"))
    rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.fail(conn, waiting))
    assert tasks.sweep_ingestions.apply(throw=True).result == {"enqueued": 0}
def test_the_sweep_connects_as_the_relay_role_only(monkeypatch):
    class Credential:
        username, host, port, database, password = "data_readiness", "h", 5432, "d", "p"
    monkeypatch.setattr(tasks.config, "db_credential", lambda path_env, client=None: Credential)
    tasks.sweep_connection.cache_clear()
    with pytest.raises(RuntimeError, match="data_readiness_relay"):
        tasks.sweep_connection()
    tasks.sweep_connection.cache_clear()
# ---------------------------------------------------------------------------------------------- least privilege
def test_the_relay_role_reads_five_columns_of_open_rows_and_writes_nothing(rt, relay, migrated):
    open_one = submit(rt)
    finished = submit(rt, records=["x"])
    with relay() as conn:
        assert scalar_of(conn, f"SELECT count(*) FROM {SCHEMA}.ingestion WHERE id = %s", (open_one,)) == 1
        assert scalar_of(conn, f"SELECT count(*) FROM {SCHEMA}.ingestion WHERE id = %s", (finished,)) == 0, "completed rows are invisible to it"
        conn.execute(f"SELECT id, tenant_id, status, received_at, updated_at FROM {SCHEMA}.ingestion")
        for column in ("source_system", "source_type", "received", "accepted", "rejected", "ambiguous", "duplicate", "completed_at"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(f"SELECT {column} FROM {SCHEMA}.ingestion")
            conn.rollback()
        for statement in (f"UPDATE {SCHEMA}.ingestion SET status = 'failed'", f"DELETE FROM {SCHEMA}.ingestion",
                          f"INSERT INTO {SCHEMA}.ingestion (id, tenant_id, source_type, source_system) VALUES (gen_random_uuid(), '{TENANT_A}', 'erp', 'x')",
                          f"SELECT count(*) FROM {SCHEMA}.raw_record", f"SELECT count(*) FROM {SCHEMA}.normalized_record"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(statement)
            conn.rollback()
    with connect(migrated, SCHEMA) as conn:
        assert scalar_of(conn, f"SELECT count(*) FROM {SCHEMA}.ingestion") == 0, "without a tenant even the owner role sees nothing"
def scalar_of(conn, sql, params=()):
    return conn.execute(sql, params).fetchone()[0]
def test_updated_at_moves_on_every_update_and_only_then(rt, relay):
    ingestion = submit(rt)
    def stamp():
        with relay() as conn:
            return scalar_of(conn, f"SELECT updated_at FROM {SCHEMA}.ingestion WHERE id = %s", (ingestion,))
    first = stamp()
    time.sleep(0.05)
    assert stamp() == first, "reading changes nothing"
    rt.tenant_db.in_tenant_transaction(TENANT_A, lambda conn: pipeline.start(conn, ingestion))
    assert stamp() > first

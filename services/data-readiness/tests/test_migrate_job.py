"""Task 6.11: the data-readiness migration job (`python -m app.data_readiness.migrate`) upgrades an empty bootstrapped PostgreSQL
(Testcontainers; the `database` fixture of test_migrations) to head as the data_readiness role, a second run changes nothing,
the credential reaches the migration environment only for the run, and no other role may run it. Needs Docker."""
from __future__ import annotations
import os
import psycopg
import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from app.data_readiness import config, migrate
from test_migrations import SCHEMA, SERVICE, connect, database  # noqa: F401 (fixture)
def head() -> str:
    return ScriptDirectory.from_config(Config(str(SERVICE / "alembic.ini"))).get_current_head()
def test_the_job_upgrades_to_head_and_a_second_run_is_a_no_op(database):
    url = f"postgresql+psycopg://{database['host']}:{database['port']}/autoreliance"
    assert migrate.upgrade(url, database["credentials"][SCHEMA]) == head()
    with connect(database, SCHEMA) as conn:
        assert conn.execute(f"SELECT version_num FROM {SCHEMA}.alembic_version").fetchone()[0] == head()
        tables = {r[0] for r in conn.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = %s", (SCHEMA,))}
        before = conn.execute(f"SELECT count(*) FROM {SCHEMA}.ingestion").fetchone()[0]
    assert {"ingestion", "can_log", "decoded_signal", "outbox", "inbox_event", "canonical_vehicle"} <= tables
    assert migrate.upgrade(url, database["credentials"][SCHEMA]) == head()
    with connect(database, SCHEMA) as conn:
        assert conn.execute(f"SELECT count(*) FROM {SCHEMA}.alembic_version").fetchone()[0] == 1
        assert conn.execute(f"SELECT count(*) FROM {SCHEMA}.ingestion").fetchone()[0] == before
def test_the_credential_is_in_the_environment_only_during_the_run(database):
    url = f"postgresql+psycopg://{database['host']}:{database['port']}/autoreliance"
    migrate.upgrade(url, database["credentials"][SCHEMA])
    assert "DATA_READINESS_DB_PASSWORD" not in os.environ and "DATA_READINESS_DB_URL" not in os.environ
    with pytest.raises(Exception):
        migrate.upgrade(url, "not the credential")
    assert "DATA_READINESS_DB_PASSWORD" not in os.environ
def test_main_reads_the_credential_from_vault_and_refuses_another_role(database, monkeypatch, capsys):
    good = config.DbCredential(database["host"], database["port"], "autoreliance", SCHEMA, database["credentials"][SCHEMA])
    monkeypatch.setattr(config, "db_credential", lambda path_env, client=None: good)
    assert migrate.main() == 0
    out = capsys.readouterr().out
    assert head() in out and database["credentials"][SCHEMA] not in out
    other = config.DbCredential(database["host"], database["port"], "autoreliance", "legacy_integration", database["credentials"]["legacy_integration"])
    monkeypatch.setattr(config, "db_credential", lambda path_env, client=None: other)
    with pytest.raises(RuntimeError, match="data_readiness role only"):
        migrate.main()
def test_another_role_cannot_run_the_migrations_even_when_asked_to(database):
    url = f"postgresql+psycopg://{database['host']}:{database['port']}/autoreliance"
    with pytest.raises(Exception):
        migrate.upgrade(url, database["credentials"]["legacy_integration"])

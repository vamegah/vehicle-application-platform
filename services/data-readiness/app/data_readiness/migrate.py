"""Runs the Alembic migrations of data-readiness (`python -m app.data_readiness.migrate`; task 6.11). The deployment runs it once,
before the API, the worker, and the beat start (the `data-readiness-migrate` job of platform/docker-compose.yml). It reads
the credential of the data_readiness login role from Vault (the one path AUTORELIANCE_DB_VAULT_PATH names), hands it to
migrations/env.py through this process's environment only, and upgrades to head as that role and no other. A second run is a
no-op. Nothing is printed except the revision reached."""
from __future__ import annotations
import os
import sys
from pathlib import Path
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from . import config
SERVICE = Path(__file__).resolve().parents[2]
def upgrade(url_without_credentials: str, credential: str) -> str:
    """Upgrade to head with the given location and credential; return the head revision."""
    os.environ["DATA_READINESS_DB_URL"], os.environ["DATA_READINESS_DB_PASSWORD"] = url_without_credentials, credential
    try:
        alembic = Config(str(SERVICE / "alembic.ini"))
        alembic.set_main_option("script_location", str(SERVICE / "migrations"))
        command.upgrade(alembic, "head")
        return ScriptDirectory.from_config(alembic).get_current_head()
    finally:
        os.environ.pop("DATA_READINESS_DB_PASSWORD", None)
        os.environ.pop("DATA_READINESS_DB_URL", None)
def main() -> int:
    credential = config.db_credential(config.DB_PATH_ENV)
    if credential.username != "data_readiness":
        raise RuntimeError("the migrations run as the data_readiness role only")
    head = upgrade(f"postgresql+psycopg://{credential.host}:{credential.port}/{credential.database}", credential.password)
    print(f"data-readiness migrations are at {head}")
    return 0
if __name__ == "__main__":
    sys.exit(main())

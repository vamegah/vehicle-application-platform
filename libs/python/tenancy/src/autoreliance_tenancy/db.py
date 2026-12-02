"""Tenant-scoped PostgreSQL access with psycopg (design "PostgreSQL row-level security", Req 15.2). Install the `db` extra.

Every transaction sets app.tenant_id with set_config(..., true), the function form of SET LOCAL, so the value ends with
the transaction and a pooled connection never carries a tenant into the next one. Without a tenant the library
refuses: query_current_tenant returns no rows and records an error (log line and missing_tenant_count), and the
transaction methods raise MissingTenantError. No SQL reaches the database in either case. Row-level security is the
second barrier: a connection used without this class sees zero rows.
"""
from __future__ import annotations

import logging
import uuid
from contextlib import AbstractContextManager
from typing import Callable, TypeVar

from . import context
from .principal import MissingTenantError, TenantPrincipal

LOG = logging.getLogger(__name__)
T = TypeVar("T")


class TenantDb:
    def __init__(self, connection: Callable[[], AbstractContextManager]):
        """connection() returns a context manager yielding a psycopg connection (for example psycopg_pool's
        pool.connection, or a function that opens and closes one)."""
        self._connection = connection
        self.missing_tenant_count = 0

    def in_transaction(self, principal: TenantPrincipal | None, work: Callable[..., T]) -> T:
        if not isinstance(principal, TenantPrincipal):
            raise self._missing("in_transaction")
        return self.in_tenant_transaction(principal.tenant_id, work)

    def in_current_tenant_transaction(self, work: Callable[..., T]) -> T:
        p = context.tenant()
        if p is None:
            raise self._missing("in_current_tenant_transaction")
        return self.in_tenant_transaction(p.tenant_id, work)

    def in_tenant_transaction(self, tenant: uuid.UUID | None, work: Callable[..., T]) -> T:
        """For callers whose tenant was verified another way: a Kafka consumer after the inbox tenant check."""
        if tenant is None:
            raise self._missing("in_tenant_transaction")
        with self._connection() as conn:
            with conn.transaction():
                conn.execute("SELECT set_config('app.tenant_id', %s, true)", (str(uuid.UUID(str(tenant))),))
                return work(conn)

    def query_current_tenant(self, sql: str, params=()) -> list:
        """A read in the current request's tenant; with no tenant, no rows and a recorded error."""
        p = context.tenant()
        if p is None:
            self._record("query_current_tenant")
            return []
        return self.in_tenant_transaction(p.tenant_id, lambda conn: conn.execute(sql, params).fetchall())

    def _missing(self, operation: str) -> MissingTenantError:
        self._record(operation)
        return MissingTenantError(f"{operation} refused: no tenant")

    def _record(self, operation: str) -> None:
        self.missing_tenant_count += 1
        LOG.error("tenant-scoped %s refused: no verified tenant in the current context", operation)

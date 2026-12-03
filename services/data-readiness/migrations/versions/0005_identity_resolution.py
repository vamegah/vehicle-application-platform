"""Entity_Resolver tables (task 6.2; decided by the user on 2026-12-03).
identity_alias maps every identifier set ever seen for an entity (its keyed HMAC-SHA256 hash, never the raw value) to
the Canonical_ID it resolved to. A record whose identifier sets map to more than one Canonical_ID is ambiguous
(Req 1.8). identity_resolution_issue stores rejected and ambiguous records with a reason code that names the field,
never its value (Req 1.7), so the data quality report of task 6.7 can count them. Both tables carry tenant_id and are
tenant-scoped through the shared function of task 1.3 (forced row-level security).
Every hash (identifier_hash here, and source_identifier_hash and vin_hash of the 0004 tables) is HMAC-SHA256 under the
tenant's identity key at kv/tenants/<tenantId>/identity/hmac, so equal identifiers of two tenants never share a hash.
Revision ID: 0005_identity_resolution
Revises: 0004_domain_tables
Create Date: 2026-12-03
"""
from __future__ import annotations
from alembic import op
revision = "0005_identity_resolution"
down_revision = "0004_domain_tables"
branch_labels = None
depends_on = None
S = "data_readiness"
HEX64 = "~ '^[0-9a-f]{64}$'"
ENTITY_TYPES = "('vehicle', 'component-instance', 'software-artifact', 'configuration-snapshot')"
TABLES = {
    "identity_alias": f"""
        CREATE TABLE {S}.identity_alias (
            tenant_id       uuid        NOT NULL,
            entity_type     text        NOT NULL CHECK (entity_type IN {ENTITY_TYPES}),
            identifier_hash text        NOT NULL CHECK (identifier_hash {HEX64}),
            canonical_id    uuid        NOT NULL,
            created_at      timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (tenant_id, entity_type, identifier_hash)
        )""",
    "identity_resolution_issue": f"""
        CREATE TABLE {S}.identity_resolution_issue (
            id                      uuid        PRIMARY KEY,
            tenant_id               uuid        NOT NULL,
            entity_type             text        NOT NULL CHECK (entity_type IN {ENTITY_TYPES}),
            status                  text        NOT NULL CHECK (status IN ('rejected', 'ambiguous')),
            reason                  text        NOT NULL CHECK (reason ~ '^[a-z][a-z-]*(:[A-Za-z][A-Za-z0-9.\\[\\]]*)?$'),
            source_system           text        NOT NULL,
            identifier_hashes       jsonb       NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(identifier_hashes) = 'array'),
            candidate_canonical_ids jsonb       NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(candidate_canonical_ids) = 'array'),
            created_at              timestamptz NOT NULL DEFAULT now(),
            resolved_at             timestamptz,
            CHECK (status = 'ambiguous' OR jsonb_array_length(candidate_canonical_ids) = 0)
        )""",
}
INDEXES = (
    f"CREATE INDEX identity_alias_canonical ON {S}.identity_alias (tenant_id, canonical_id)",
    f"CREATE INDEX identity_resolution_issue_open ON {S}.identity_resolution_issue (tenant_id, source_system, status) "
    "WHERE resolved_at IS NULL",
)
def upgrade() -> None:
    for table, ddl in TABLES.items():
        op.execute(ddl)
        op.execute(f"SELECT platform.enable_tenant_rls('{S}.{table}')")
    for ddl in INDEXES:
        op.execute(ddl)
def downgrade() -> None:
    for table in reversed(list(TABLES)):
        op.execute(f"DROP TABLE {S}.{table}")

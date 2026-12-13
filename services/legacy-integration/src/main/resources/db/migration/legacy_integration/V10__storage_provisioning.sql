-- The record of the dedicated-bucket provisioning of each tenant (task 7.12b; decided by the user on 2026-12-13). Runs as the
-- `legacy_integration` role. storage-provision writes one row, with the audit.event.recorded outbox row of the provisioning, in one
-- tenant transaction after it has created the buckets, the keys and grants, and the Vault credentials; a re-run that finds the row
-- emits no second event. The row holds the approval reference, the two bucket names, and the claimed operator, never a credential.
CREATE TABLE legacy_integration.storage_provisioning (
    tenant_id      uuid        NOT NULL PRIMARY KEY,
    approval_ref   text        NOT NULL CHECK (approval_ref ~ '^DEC-[0-9]{4}-[0-9]{2}-[0-9]{2}-[a-z0-9]+(-[a-z0-9]+)*$'),
    reason         text        NOT NULL CHECK (reason IN ('physical-isolation', 'cost-allocation', 'retention-profile')),
    raw_bucket     text        NOT NULL CHECK (length(raw_bucket) BETWEEN 3 AND 63),
    text_bucket    text        NOT NULL CHECK (length(text_bucket) BETWEEN 3 AND 63),
    operator       text        NOT NULL CHECK (length(operator) BETWEEN 1 AND 256),
    audit_event_id uuid        NOT NULL,
    provisioned_at timestamptz NOT NULL DEFAULT now()
);
SELECT platform.enable_tenant_rls('legacy_integration.storage_provisioning');

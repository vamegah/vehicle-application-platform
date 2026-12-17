# Tenant onboarding runbook (ADR-021, ADR-022)

Each storage adapter reads a tenant's layout from Vault once, when it starts, and keeps it in memory (ADR-021). It never reads Vault on
a request. Onboarding a tenant therefore needs a rollout: until the deployables that hold a storage adapter restart, they do not know the
tenant, and they refuse it (fail closed). They never guess `shared` for an unknown tenant. Design: "Tenant storage onboarding and layout
change" in `.kiro/specs/autoreliance-phase1-foundation-release-wedge/design.md`.

## Steps

1. **Provision `kv/tenants/<tenantId>/storage/layout` + credentials + KMS key.**
   - Layout entry `kv/tenants/<tenantId>/storage/layout`. For the default shared layout, write `storage.layout=shared` (or no entry).
     For an approved dedicated pair, follow the approval path in [`docs/storage-conformance.md`](../storage-conformance.md) first: the
     dated decision record, the `dedicated` entry with its reason, approval reference and approval date, then `storage-provision`.
   - Credentials `kv/tenants/<tenantId>/storage/legacy-integration` (read and write) and `kv/tenants/<tenantId>/storage/data-readiness`
     (read on the text bucket only). `storage-provision` writes both for a dedicated tenant.
   - KMS key `kv/tenants/<tenantId>/storage/kms`, field `keyArn` (the key ARN, not an alias). The `prod` profile refuses to start when a
     tenant of the registry has no verified, enabled key (task 7.10). Local development uses no KMS key.
   - Add the tenant to the tenant registry of the deployables: `autoreliance.connectors.tenants` of `legacy-integration` and the authorized
     tenants of `data-readiness` (`SEED_TENANT_IDS` in compose). The registry is read at startup too, so it takes effect with step 2.
2. **Trigger the next rollout (automatic on merge, or explicit `kubectl rollout restart` if the pipeline does not auto-deploy).** Roll out
   every deployable that holds a storage adapter: `data-platform` (`legacy-integration` and `data-readiness`). In compose, recreate
   `legacy-integration` and `data-readiness-consumer`. Owner of the rollout trigger: the platform owner (the user, in Phase 1), consistent
   with the single-approver rule.
3. **Verify via the `/admin/v1/layout/<tenantId>` read-back or a smoke ingest.** Either method is enough:
   - **Smoke ingest:** run `scripts/verify-tenant-onboarding --tenant <tenantId>`. It ingests one fictional labeled document for the
     tenant through the normal flow (`legacy-integration` discovery, the object store, `document.text.extracted`, `data-readiness`),
     checks that the object sits in the bucket and key the tenant's layout resolves to, and checks that `data-readiness` stored its text.
     It exits 0 when the tenant is served and non-zero, naming the tenant, when it is not. It makes no call to any `/admin/` route, so it
     is independent of the read-back. The smoke ingest stays a verification method: it also proves that `data-readiness` serves the
     tenant. Phase 1 runs it against compose. A Kubernetes variant is deferred (decided by the user on 2026-12-17): `platform/k8s/` holds the application workloads only, with no Vault, Garage, Kafka, or PostgreSQL manifests, and the script reads those through the compose network.
   - **Aggregate read-back:** `GET /admin/v1/layout/<tenantId>` (task 7.15), as a platform operator. It reports the Vault value and the
     layout cached by `data-readiness` and by the `legacy-integration` storage adapter, each with `loadedAt`, plus `consistent` and a
     `recommendation` that names the process to restart. The read-back proves that no cache is stale; the smoke ingest proves the
     end-to-end flow.
4. **Confirm the tenant is served.** Record the result of step 3 with the time. Until the rollout of step 2 has completed, an unknown
   tenant is refused (`LAYOUT_UNKNOWN_TENANT` in `legacy-integration`, `layout-unknown-tenant` in `data-readiness`), and the smoke ingest
   fails for it.

## SLA

SLA: 4 business hours from Vault provisioning to verified serving, during platform owner working hours. Vault writes outside business hours are deferred to the next business day. Owner: platform owner (Phase 1). Revisit trigger: when a second engineer or on-call rotation is established (Phase 2), replace with an on-call SLA and a documented escalation path.

## Phase 2 upgrade (ADR-022)

Replace read-once-at-startup with an explicit `POST /admin/v1/layout/<tenantId>/refresh` endpoint that re-reads only that tenant's layout
from Vault after the operator verifies migration. The refresh is explicit and operator-triggered: it is not a TTL and does not operate on
a timer. Trigger: the tenant count exceeds 20, or the onboarding cadence exceeds what the current rollout frequency can support. It is
approved for Phase 2 only and is not implemented in Phase 1: until then, onboarding a tenant and changing a layout take effect only
after the rollout of step 2.

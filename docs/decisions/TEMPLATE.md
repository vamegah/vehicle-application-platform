# DEC-YYYY-MM-DD-<slug>: dedicated bucket pair for tenant `<tenantId>`

<!-- Copy this file to DEC-YYYY-MM-DD-<slug>.md. Fictional values only in examples. No credentials, key ARNs, or object content. -->

| Field | Value |
|---|---|
| Decision-record ID | `DEC-YYYY-MM-DD-<slug>` (equals `storage.layout.approval-ref`) |
| Tenant | `<tenantId>` (lowercase UUID) |
| Reason | one of `physical-isolation`, `cost-allocation`, `retention-profile` (equals `storage.layout.reason`) |
| Requested by | tenant administrator, `<principal>`, `<YYYY-MM-DD>` |
| Approved by | platform owner, `<principal>` (the single approver in Phase 1) |
| Approved at | `<YYYY-MM-DD>` or `<YYYY-MM-DDThh:mm:ssZ>` (equals `storage.layout.approved-at`) |
| Environments | `<env>`, … |
| Buckets | `autoreliance-raw-<env>-<tenantId>`, `autoreliance-text-<env>-<tenantId>` (at most 63 characters each) |
| Supersedes | none, or the decision-record ID it replaces |

## Request

What the tenant's contract requires that a key prefix in the shared buckets cannot express: physical isolation, a separate
cost allocation, or a retention or immutability profile (for example Object Lock, or a separate lifecycle or replication
target).

## Check before approval

- [ ] The tenant has zero stored objects: no committed `document` or `document_extraction` rows, and no object under
      `<tenantId>/raw/` or `<tenantId>/text/` in the shared buckets. Otherwise this is a layout change for a tenant with
      data. It needs the Phase 2 migration path (ADR-022) and its own decision, and `storage-provision` refuses it with
      `LAYOUT_CHANGE_REQUIRES_MIGRATION`.
- [ ] The bucket names are at most 63 characters.
- [ ] The backend of each environment can provision the pair (see the approval path in `docs/storage-conformance.md`).

## Decision

Approved / rejected, with the reason.

## Rollout

1. Write the layout entry `kv/tenants/<tenantId>/storage/layout`: `storage.layout=dedicated`, `storage.layout.reason`,
   `storage.layout.approval-ref`, `storage.layout.approved-at`.
2. Run `storage-provision` for the tenant.
3. Roll out every deployable that holds a storage adapter (`data-platform`: `legacy-integration` and `data-readiness`). The
   exception takes effect only when the rollout completes.
4. Record here the date each environment completed, and the `audit.event.recorded` event of the provisioning.

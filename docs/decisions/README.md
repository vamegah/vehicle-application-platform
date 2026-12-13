# Decision records

Dated decision records live here, one file per decision. In Phase 1 the only kind recorded here is the
dedicated-bucket exception of ADR-018: approving it gives a tenant its own bucket pair,
`autoreliance-raw-{env}-{tenantId}` and `autoreliance-text-{env}-{tenantId}`, instead of its key prefix in the two shared
buckets. The approval path is described in [`docs/storage-conformance.md`](../storage-conformance.md#dedicated-bucket-exception-approval-path-and-rollout).

## Naming

- File: `DEC-YYYY-MM-DD-<slug>.md`. `YYYY-MM-DD` is the approval date, and `<slug>` is lowercase letters and digits in
  hyphenated words (for example `DEC-2027-01-15-retention-profile-tenant-4f2a`).
- The file name without `.md` is the **decision-record ID**. It is the value of `storage.layout.approval-ref` in the tenant's
  layout entry at `kv/tenants/<tenantId>/storage/layout`. `legacy-integration` and `data-readiness` refuse to start when a
  `dedicated` entry has an approval reference that is not of this form.
- Start from [`TEMPLATE.md`](TEMPLATE.md). Never edit an approved record. A changed decision is a new record that names the
  one it supersedes.

## Rules

- No real automaker data and no secrets. A record names the tenant by its tenant ID only. It never contains a credential, a
  key ARN, or object content.
- Phase 1 allows a dedicated pair only at onboarding, for a tenant with zero stored objects. A tenant that already has
  objects needs the Phase 2 migration path of ADR-022, which needs its own dated decision. Until then the layout change is
  refused with `LAYOUT_CHANGE_REQUIRES_MIGRATION`.

# StorageProvider conformance (task 7.9)

The conformance suite checks that the two StorageProvider adapters behave the same on every object store, and that each store enforces
what the design relies on it to enforce (ADR-014 as amended by ADR-018, ADR-019, ADR-020). One adapter class per context serves every
backend and both layouts; only the backend settings, the layout entry, and the credentials differ.

| Suite | Code | Backend | Results file |
|---|---|---|---|
| Java, legacy-integration (read-write) | `services/legacy-integration/src/test/java/com/autoreliance/legacyintegration/storage/StorageConformanceGarageTest.java` | Garage | `services/legacy-integration/target/storage-conformance/java-garage.json` |
| Python, data-readiness (read-only, text bucket) | `services/data-readiness/tests/test_storage_conformance.py` | Garage | `services/data-readiness/target/storage-conformance/python-garage.json` |
| SMOKE TEST, shared-layout cross-tenant check | `services/legacy-integration/src/test/java/com/autoreliance/legacyintegration/storage/StorageConformanceSeaweedSmokeTest.java` | SeaweedFS | `services/legacy-integration/target/storage-conformance/java-seaweedfs-smoke.json` |
| Java and Python, external backend | `StorageConformanceExternalTest.java`, `tests/test_storage_conformance_external.py` | the file of `STORAGE_CONFORMANCE_BACKEND` | `java-<name>.json`, `python-<name>.json` |
| SMOKE TEST, the external mode end to end | `StorageConformanceExternalSeaweedTest.java`, `tests/test_storage_conformance_external_seaweed.py` | SeaweedFS from a generated backend file | `java-seaweedfs-external-mode.json`, `python-seaweedfs-external-mode.json` |

Every check records one outcome: `PASSED`, `NOT_APPLICABLE` (the check is aborted and reported skipped, never passed), or `BLOCKED` (the
backend could not be verified, so the check did not run). `scripts/storage_conformance_report.py` turns the results files into the CI
verdict: `BLOCKED` fails the job and is reported as BLOCKED, never as success.

## What the suites check

Through the adapter, under the shared and the dedicated layout:

- the operations: `put`, `get`, `head`, `delete`, `listOlderThan` (Java); `get_object`, `head_object` (Python, read-only);
- SHA-256 verification on `put` and `get` (Java); the returned bytes hash to the text object's SHA-256 (Python; the document consumer
  compares it with `textSha256`);
- the when-required checksum settings of both clients, and no checksum header on the wire;
- single-object `DeleteObject` (no multi-object delete);
- read-after-write for a new object;
- refusal of a foreign bucket or key (another tenant's prefix, the other role's bucket, a name that only shares a prefix, a traversal key)
  before any request is sent.

At the store, with a raw SDK client that bypasses the adapter:

- the raw-bucket denial: the `data-readiness` credential gets 403 on `GetObject` and `ListBucket` of the raw bucket and 403 on a write or
  delete in the text bucket (every backend and layout, Garage included);
- the cross-tenant check: a request for tenant A's object made with tenant B's credential gets 403 or 404.

Negative fixtures prove the store-level checks detect over-broad grants: a `data-readiness` key granted the raw bucket (each extra
permission is reported), and a tenant key granted another tenant's bucket (Garage, dedicated layout) or a whole shared bucket (SeaweedFS).

## Backend capability matrix

| Backend | `prefixPolicies` | Raw-versus-text separation (bucket grants) | Tenant isolation inside a shared bucket | Store-level cross-tenant check, shared layout | Dedicated layout | Role |
|---|---|---|---|---|---|---|
| Garage v2.6.0 (dev, CI) | false | Enforced by the store | Not enforced by the store: the adapter check is the only barrier | NOT_APPLICABLE; the gap test and the mitigation test run instead | Store enforces (bucket grants) | Dev and CI default |
| SeaweedFS 4.55 (CI container only) | true | Enforced by the store | Enforced by prefix-scoped identities (`Read:<bucket>/<tenantId>/<role>/*`) | Runs, as a SMOKE TEST | Not run | Smoke test; never release evidence |
| Ceph RGW (production, on-prem) | true | Enforced by the store | Enforced by bucket or user policies | Must run before production | Must run before production | Production |
| AWS S3 (production, cloud) | true | Enforced by the store | Enforced by IAM and bucket policies | Must run before production | Must run before production | Production |

## Dev-only Garage limitation

Garage's permission model is per access key per bucket (read, write, owner); it has no prefix scoping. So in dev:

- raw-versus-text separation holds: the raw and text buckets are separate and `data-readiness` has no grant on raw;
- tenant-within-text isolation relies on the adapter check only: on Garage under the shared layout, a raw client holding another tenant's
  dev credential can read tenant A's text object. `garage_shared_layout_cross_tenant_gap_is_documented` asserts that this read SUCCEEDS,
  so the limitation is visible and the suite fails loudly if Garage ever gains prefix scoping; the mitigation test asserts that the same
  read through the adapter is refused before any request is sent. The store-level cross-tenant check is `NOT_APPLICABLE` there and is
  never reported passed.
- **A denied write leaves its connection unusable (Garage v2.6.0, found 2026-12-16).** Garage answers a denied `PutObject` with 403
  before it has read the request body, and keeps the connection. Under load the unread bytes are parsed as the start of the next request
  on that connection: that request fails with `400 InvalidRequest` (`Bad request: Unknown method`) or a closed connection, although its
  own permission is correct. Reproduced against the pinned image with the container limited to 0.2 CPU and background writes (120 of 250
  passes of the store-level raw-bucket denial failed); a fresh client after the denied write, or no write before, never failed. The
  tests therefore never reuse a client after a denied write: `raw_bucket_denial` closes its client right after the denied
  `PutObject`, and the compose smoke tests and the consumer store-level check give each denied write its own client. A client of the
  platform that is refused a write on Garage may therefore see one failed request on that connection. The Java adapter classifies such a
  failure as a store error that is retried (the extraction worker as a transient failure, document discovery on its next tick); that
  has not been tested under this load. The production backends (AWS S3, Ceph RGW) are not known to behave this way.

## The SeaweedFS run is a smoke test

The shared-layout cross-tenant check runs in CI against the digest-pinned SeaweedFS image of `DEPENDENCIES.lock.md`
(`chrislusf/seaweedfs:4.55@sha256:7ca46aea...`), a CI test container that does not run in dev while the ADR-019 trigger is unmet. Its
S3 identities are scoped per tenant and role with path actions; the trailing `/*` is required (`Read:<bucket>/<tenantId>/text/*`;
without it SeaweedFS 4.55 refuses even the tenant's own prefix, checked on 2026-12-10).

It is NOT the authoritative proof of prefix-scoped isolation: SeaweedFS prefix-scoped IAM has known bugs (for example seaweedfs issue
9788). A green SeaweedFS run is never release evidence, and neither the Release_Gate nor the pre-production checklist may accept it. Its
results file carries the label "SMOKE TEST: never release evidence".

When the ledger digest cannot be verified (the row has no digest, the image cannot be pulled, or the pulled repository digest differs)
every check is recorded `BLOCKED` and the job fails with a BLOCKED verdict; it is never `PASSED`.

## Running the suites

Garage and SeaweedFS run in Testcontainers; Docker must be running.

```sh
# Java suite against Garage (both layouts) and the SeaweedFS smoke test
cd services/legacy-integration
mvn test -Dtest=StorageConformanceGarageTest,StorageConformanceSeaweedSmokeTest,DigestGateTest
# Python suite against Garage (both layouts)
cd services/data-readiness
python -m pytest -q -rs tests/test_storage_conformance.py
# Verdict (exit 1 on BLOCKED or on a missing or malformed results file)
python scripts/storage_conformance_report.py services/legacy-integration/target/storage-conformance/*.json \
  services/data-readiness/target/storage-conformance/python-garage.json
```

CI runs the same commands in `.github/workflows/storage-conformance.yml` (jobs `java-garage`, `python-garage`, `seaweedfs-smoke`) on
every change to a StorageProvider adapter, the layout resolvers, `platform/garage/` (bootstrap script and configuration),
`platform/docker-compose.yml` (the Garage digest), `DEPENDENCIES.lock.md` (the Garage and SeaweedFS digests), the report, or the
workflow.

## Ceph RGW and AWS S3 (pre-production)

The same checks run against an external backend from a description file (task 7.9d): `StorageConformanceExternalTest` (Java) and
`tests/test_storage_conformance_external.py` (Python) read the file named by `STORAGE_CONFORMANCE_BACKEND`. Without the variable both
are skipped as NOT RUN and write no results file, so nothing is reported passed. The mode is proved end to end in CI against a SeaweedFS
container that the test provisions itself (`StorageConformanceExternalSeaweedTest`, `tests/test_storage_conformance_external_seaweed.py`;
results `java-seaweedfs-external-mode.json` and `python-seaweedfs-external-mode.json`, labelled SMOKE TEST).

The file is kept outside the repository and holds no secret: each credential names the two environment variables that hold its access key
and secret, exported from a non-production Vault path before the run. A file with a missing item, an `http` endpoint for a backend declared
`production`, a secret value, or an unset variable is refused with every problem listed.

```json
{
  "name": "ceph-rgw-staging",
  "production": true,
  "endpoint": "https://rgw.staging.example.internal",
  "region": "default",
  "pathStyle": true,
  "prefixPolicies": true,
  "env": "stg",
  "tenants": {
    "a": "<uuid of a fictional shared tenant A>",
    "b": "<uuid of a fictional shared tenant B>",
    "dedicated": "<uuid of a fictional dedicated tenant>"
  },
  "credentials": {
    "legacy-integration:a":         {"accessKeyIdEnv": "SC_LI_A_KEY", "secretAccessKeyEnv": "SC_LI_A_SECRET"},
    "legacy-integration:b":         {"accessKeyIdEnv": "SC_LI_B_KEY", "secretAccessKeyEnv": "SC_LI_B_SECRET"},
    "legacy-integration:dedicated": {"accessKeyIdEnv": "SC_LI_D_KEY", "secretAccessKeyEnv": "SC_LI_D_SECRET"},
    "data-readiness:a":             {"accessKeyIdEnv": "SC_DR_A_KEY", "secretAccessKeyEnv": "SC_DR_A_SECRET"},
    "data-readiness:b":             {"accessKeyIdEnv": "SC_DR_B_KEY", "secretAccessKeyEnv": "SC_DR_B_SECRET"},
    "data-readiness:dedicated":     {"accessKeyIdEnv": "SC_DR_D_KEY", "secretAccessKeyEnv": "SC_DR_D_SECRET"},
    "negative:data-readiness-over-broad": {"accessKeyIdEnv": "SC_NEG_DR_KEY", "secretAccessKeyEnv": "SC_NEG_DR_SECRET"},
    "negative:tenant-b-over-broad":       {"accessKeyIdEnv": "SC_NEG_B_KEY", "secretAccessKeyEnv": "SC_NEG_B_SECRET"}
  }
}
```

Provision, before the run, exactly what the design's production policies describe; the suite creates no bucket, key, or policy:

- buckets `autoreliance-raw-<env>` and `autoreliance-text-<env>`, and the dedicated pair `autoreliance-{raw,text}-<env>-<dedicated>`;
- `legacy-integration:a` and `:b`: `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` on `autoreliance-raw-<env>/<tenantId>/raw/*` and
  `autoreliance-text-<env>/<tenantId>/text/*`, and `s3:ListBucket` on each bucket with `StringLike` on `s3:prefix` equal to
  `<tenantId>/raw/*` or `<tenantId>/text/*`; no owner or bucket-management right;
- `legacy-integration:dedicated`: the same on the tenant's own buckets;
- `data-readiness:<tenant>`: `s3:GetObject` on the tenant's text prefix (`autoreliance-text-<env>/<tenantId>/text/*`, or its own text
  bucket for the dedicated tenant) and `s3:ListBucket` on that text bucket with `StringLike` on `s3:prefix` equal to `<tenantId>/text/*`;
  no write or delete, and no statement that names a raw bucket. The list right is what makes AWS S3 answer a `GetObject` of a missing key
  with 404 rather than 403, so the adapter can tell a missing text object from a denial (found on real S3, decided on 2026-12-17);
- the two negative fixtures, deliberately over-broad, in the non-production account only: `negative:data-readiness-over-broad` with
  `s3:GetObject` and `s3:ListBucket` on the raw bucket and `s3:PutObject` and `s3:DeleteObject` on the text bucket;
  `negative:tenant-b-over-broad` with `s3:GetObject` on tenant A's text prefix.

Run (the suite deletes every object it wrote and fails if one is left):

```sh
export STORAGE_CONFORMANCE_BACKEND=/secure/path/ceph-rgw-staging.json   # plus the SC_* variables, exported from Vault
cd services/legacy-integration && mvn test -Dtest=StorageConformanceExternalTest
cd services/data-readiness && python -m pytest -q -rs tests/test_storage_conformance_external.py
python scripts/storage_conformance_report.py services/legacy-integration/target/storage-conformance/java-ceph-rgw-staging.json \
  services/data-readiness/target/storage-conformance/python-ceph-rgw-staging.json
```

On a backend with `prefixPolicies: true` every check must be PASSED, the shared-layout store-level cross-tenant check included; only the
Garage gap test is NOT_APPLICABLE. If a backend is incompatible, change the adapter, not the image or the backend.

### Pre-production checklist

Run before the first production deployment. Each item stays NOT YET RUN until it has run against the named backend; a SeaweedFS run never
satisfies an item (the SeaweedFS external-mode run only proves that the runner works).

| Item | Ceph RGW | AWS S3 |
|---|---|---|
| External-backend runner mode for the Java and Python suites | BUILT (task 7.9d; proved on SeaweedFS in CI) | BUILT (task 7.9d) |
| Backend file and credentials provisioned with the production policies (above) | PASSED on a sandbox cluster, 2026-12-18 | PASSED in a sandbox account, 2026-12-17 |
| Java suite, shared layout, every check PASSED (store-level cross-tenant included) | PASSED on a sandbox cluster, 2026-12-18 | PASSED in a sandbox account, 2026-12-17 |
| Java suite, dedicated layout, every check PASSED | PASSED on a sandbox cluster, 2026-12-18 | PASSED in a sandbox account, 2026-12-17 |
| Python suite, shared layout, every check PASSED | PASSED on a sandbox cluster, 2026-12-18 | PASSED in a sandbox account, 2026-12-17 |
| Python suite, dedicated layout, every check PASSED | PASSED on a sandbox cluster, 2026-12-18 | PASSED in a sandbox account, 2026-12-17 |
| Negative fixture: tenant B key granted tenant A's prefix fails the cross-tenant check | PASSED on a sandbox cluster, 2026-12-18 | PASSED in a sandbox account, 2026-12-17 |
| Negative fixture: `data-readiness` key granted the raw bucket fails the raw-bucket denial check | PASSED on a sandbox cluster, 2026-12-18 | PASSED in a sandbox account, 2026-12-17 |
| Identity quota checked for the expected tenant count (two credentials per tenant) | NOT YET RUN | NOT YET RUN |
| SSE-KMS: real key check, `prod` guard, and an encrypted put with the tenant's own key | PASSED on a sandbox cluster (Vault Transit), 2026-12-18 | PASSED in a sandbox account, 2026-12-17 |

The sandbox results are in [`docs/verification/2026-12-17-aws-s3-sandbox.md`](verification/2026-12-17-aws-s3-sandbox.md) and
[`docs/verification/2026-12-18-ceph-rgw-sandbox.md`](verification/2026-12-18-ceph-rgw-sandbox.md). They are not production runs: repeat
both columns against the production account and the production Ceph cluster before the first production deployment. The opt-in tests
`AwsSandboxEncryptionTest` (`AUTORELIANCE_AWS_SANDBOX=1`) and `CephSandboxEncryptionTest` (`AUTORELIANCE_CEPH_SANDBOX=1`) run the SSE-KMS
row; CI never sets either variable.

## Dedicated bucket exception: approval path and rollout

A tenant gets its own bucket pair, `autoreliance-raw-{env}-{tenantId}` and `autoreliance-text-{env}-{tenantId}`, only as an approved
exception (ADR-018, task 7.12). The default is the two shared buckets with the tenant as the key prefix. No code path or environment
default selects `dedicated`. The key form inside a dedicated bucket is the same (`{tenantId}/{role}/documents/...`), so only the bucket
name differs, and the same adapter class serves both layouts.

1. **Request.** The tenant administrator asks in writing and names one of three reasons: `physical-isolation`, `cost-allocation`, or
   `retention-profile` (a retention or immutability profile that a prefix cannot express, such as Object Lock or a separate lifecycle
   or replication target).
2. **Approval.** The platform owner approves. In Phase 1 the platform owner is the single approver.
3. **Recording.** The platform owner commits a dated decision record `docs/decisions/DEC-YYYY-MM-DD-<slug>.md` from
   [`docs/decisions/TEMPLATE.md`](decisions/TEMPLATE.md). Its file name without `.md` is the approval reference.
4. **Layout entry.** The operator writes `kv/tenants/<tenantId>/storage/layout` (never `kv/storage/layout/<tenantId>`):

   | Field | Value |
   |---|---|
   | `storage.layout` | `dedicated` |
   | `storage.layout.reason` | one of the three reasons |
   | `storage.layout.approval-ref` | the decision-record ID, `DEC-YYYY-MM-DD-<slug>` |
   | `storage.layout.approved-at` | the approval date, an ISO-8601 date or a timestamp with an offset |

   A `dedicated` entry without all three fields, or with a value not of these forms, is a configuration error. Both `legacy-integration`
   and `data-readiness` refuse to start (fail closed). The error names the tenant and the field, never a value.
5. **Provisioning.** The operator runs `storage-provision` for the tenant (task 7.12b). It is packaged with the `legacy-integration` image
   and uses the admin credential at `kv/platform/storage/admin`, which no service policy can read. It creates the two buckets, the
   tenant's bucket-scoped grants, and the two tenant credentials in Vault, checking before every create, and publishes one
   `audit.event.recorded` event with the tenant, reason, approval reference, and bucket names. A re-run changes nothing and emits no
   event. Phase 1 provisions Garage only. AWS S3 has the Terraform module `platform/terraform/storage/modules/dedicated-bucket` (open item 5, 2026-12-17): it is planned and tested, never
   applied by default, and `storage-provision` does not call it. The operator applies it for an approved tenant (see the storage README). Ceph RGW is an open
   item and has no module or test against a real Ceph; on AWS S3 and Ceph RGW
   backends the command refuses. In compose:

   ```sh
   docker compose --profile ops run --rm storage-provision --tenant <tenantId> --operator <principal>
   ```

   Exit 0: provisioned, or already provisioned (nothing changed, or a drifted grant or credential repaired, with no second event);
   2: refused (`LAYOUT_INVALID`, `LAYOUT_NOT_DEDICATED`, `BUCKET_NAME_TOO_LONG`, `BACKEND_NOT_SUPPORTED`,
   `LAYOUT_CHANGE_REQUIRES_MIGRATION`, or invalid arguments); 1: failed (Vault, the database, or the store). The command creates
   nothing until every check passes. It replaces the tenant's shared-bucket credentials with its dedicated keys, so the tenant keeps no
   access to the shared buckets. `--operator` is recorded in the audit event as the claimed operator: the command has no verified
   identity.
6. **Controlled rollout.** The layout is read once, at adapter initialization, and cached (ADR-021). The exception takes effect only after
   a controlled restart or rollout of every deployable that holds a storage adapter: `data-platform`, which runs `legacy-integration`
   and `data-readiness`. Until then a running adapter keeps the layout it loaded.

Onboarding rules:

- **Onboarding needs a rollout.** A tenant that was onboarded after an adapter initialized is unknown to its cached registry. That
  adapter refuses the tenant (fail closed, `LAYOUT_UNKNOWN_TENANT` in `legacy-integration`, `layout-unknown-tenant` in
  `data-readiness`) until the next rollout. It never guesses `shared`.
- **Zero stored objects only.** In Phase 1, `dedicated` is allowed only for a tenant with zero stored objects: no committed `document`
  or `document_extraction` rows, and no object under `<tenantId>/raw/` or `<tenantId>/text/` in the shared buckets. For a tenant with
  objects, `storage-provision` refuses with `LAYOUT_CHANGE_REQUIRES_MIGRATION`; `legacy-integration` refuses the tenant at adapter
  initialization with the same code, and `data-readiness` dead-letters its events (`layout-change-with-stored-objects`). Each records
  an audit event, and none falls back to the shared layout. The resolution is the Phase 2 migration path of ADR-022 (dual-write window, verified background
  migration, then the flag flip and decommission), with its own dated decision. A flag flip without migration is data loss and is not
  implemented. The adapter check also holds when `storage-provision` was bypassed and the entry was written to Vault by hand.
- **Phase 2 trigger.** When a second engineer or a security reviewer joins the project, the exception needs two approvers: the platform
  owner and security. Phase 1 has no two-approver workflow, field, or task.

## Ceph RGW SSE-KMS key check (Vault Transit)

Open item 6, decided by the user on 2026-12-17. Ceph RGW can use Vault Transit as its SSE-KMS key store (Ceph documentation, "HashiCorp Vault Integration"), so the `prod` encryption guard has a second key check beside AWS KMS. KMIP and Barbican are not implemented.

- Select it with `storage.encryption.kms.provider=vault-transit` (default `aws`). `storage.encryption.kms.vault-transit-mount` names the Transit mount (default `transit`). The AWS endpoint and region settings must be absent with this provider, and the mode must be `sse-kms`; a bad combination fails the start in every profile.
- The value stored at `kv/tenants/<tenantId>/storage/kms` (field `keyArn`, unchanged) is the Transit key name `autoreliance-<tenantId>`: the name RGW sends as the SSE key id. A name that is not the tenant's own is refused at startup, so a tenant cannot point at another tenant's key.
- The guard reads `<mount>/keys/<name>` once per tenant, within `storage.encryption.kms.timeout`, and refuses the start when the key is missing, does not support encryption and decryption, is `exportable`, or allows plaintext backup, or when a field is missing or the read fails. A refusal names the tenant and the condition, never the key name or a Vault response.
- The legacy-integration policy has `read` on `transit/keys/autoreliance-*` only, and no encrypt, decrypt, update, or list. The check uses the platform Vault. If your Ceph RGW uses a different Vault, its Transit keys are not visible to this check, so run RGW against the same Vault or extend the check first.
- Create a tenant key (operator, once per tenant): `vault write -f transit/keys/autoreliance-<tenantId> type=aes256-gcm96`. Never pass `exportable` or `allow_plaintext_backup`.
- RGW side (deployment, not code): `rgw crypt s3 kms backend = vault`, `rgw crypt vault auth = agent` (or `token` with a token file), `rgw crypt vault addr`, `rgw crypt vault secret engine = transit compat=0` (new installs: only the new Transit policy is needed), `rgw crypt vault prefix = /v1/transit` (required: without it every SSE-KMS put fails with 500, "Request to Vault failed"), and the token policy from the Ceph documentation. A token file must be readable by the RGW user only (mode 0740 or tighter, owner `ceph`), or RGW refuses it. Ceph does not renew a Vault token itself, so use the Vault agent in production. Use separate Vault containers or prefixes for SSE-KMS and SSE-S3 keys. All three settings were found and verified on a sandbox cluster on 2026-12-18.
- Not covered by the guard: that RGW accepts the key and encrypts objects. That is the pre-production storage checklist (item 7). On a sandbox cluster RGW answered an SSE-KMS put with `aws:kms` and the tenant's Transit key name, which the adapter accepts (2026-12-18).

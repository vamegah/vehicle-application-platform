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
- `data-readiness:<tenant>`: only `s3:GetObject` on the tenant's text prefix (`autoreliance-text-<env>/<tenantId>/text/*`, or its own text
  bucket for the dedicated tenant); no list, write, or delete, and no statement that names a raw bucket;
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
| Backend file and credentials provisioned with the production policies (above) | NOT YET RUN | NOT YET RUN |
| Java suite, shared layout, every check PASSED (store-level cross-tenant included) | NOT YET RUN | NOT YET RUN |
| Java suite, dedicated layout, every check PASSED | NOT YET RUN | NOT YET RUN |
| Python suite, shared layout, every check PASSED | NOT YET RUN | NOT YET RUN |
| Python suite, dedicated layout, every check PASSED | NOT YET RUN | NOT YET RUN |
| Negative fixture: tenant B key granted tenant A's prefix fails the cross-tenant check | NOT YET RUN | NOT YET RUN |
| Negative fixture: `data-readiness` key granted the raw bucket fails the raw-bucket denial check | NOT YET RUN | NOT YET RUN |
| Identity quota checked for the expected tenant count (two credentials per tenant) | NOT YET RUN | NOT YET RUN |

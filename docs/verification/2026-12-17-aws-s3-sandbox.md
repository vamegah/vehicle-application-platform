# AWS S3 pre-production storage check in a sandbox account (2026-12-17)

Open item 7, AWS half. Run by the agent at the user's request against a dedicated AutoReliance sandbox account (an AWS Organizations
member account that holds nothing else; its ID is kept out of the repository), region `us-east-1`, with an IAM user whose policy is limited
to `autoreliance-*` names. Every tenant, key, and object was fictional. Nothing ran in CI, and no credential was written to the
repository, a log, or chat: test identities were created for the run and deleted at its end.

This is evidence for the AWS S3 column of the pre-production checklist (`docs/storage-conformance.md`). It is not a production run: repeat
it in the production account before the first production deployment. The Ceph RGW column is not covered.

## What was provisioned

- The two shared buckets `autoreliance-raw-dev` and `autoreliance-text-dev`, applied with `platform/terraform/storage` (dev).
- The dedicated pair of fictional tenant `3c3c3c3c-1111-4222-8333-444444444444`, applied with `modules/dedicated-bucket` (reason
  `physical-isolation`, placeholder approval reference `DEC-2026-12-17-sandbox-check`).
- IAM users with the policies rendered by `modules/tenant-policy` and `modules/dedicated-bucket`, plus the two deliberately over-broad
  negative fixtures of the conformance suite.
- Three KMS keys: two enabled symmetric keys (tenants A and B) and one scheduled for deletion on purpose.

## Results

| Check | Result |
|---|---|
| Plan of `platform/terraform/storage` (dev) and apply: 2 buckets, public access blocks, ownership controls | PASSED (6 resources, all four public-access settings verified) |
| Apply of `modules/dedicated-bucket` for one tenant | PASSED (6 resources) |
| Isolation matrix with the IAM policy simulator (`SimulateCustomPolicy`) on the rendered policies | PASSED, 37 of 37 |
| The same matrix with real S3 calls by test users holding those policies | PASSED, 36 of 36 |
| Java conformance suite (`StorageConformanceExternalTest`), shared and dedicated layouts, negative fixtures | PASSED, 18 checks (1 not applicable: the Garage-only gap test) |
| Python conformance suite (`test_storage_conformance_external.py`), shared and dedicated layouts, negative fixtures | PASSED, 18 checks (1 not applicable) after the fix below |
| `AwsKmsKeyVerifier` against real KMS: enabled keys accepted; bare key id, pending-deletion key, unknown ARN refused | PASSED |
| `prod` encryption guard with real keys; refusal when one tenant's key is pending deletion, naming the tenant and not the ARN | PASSED |
| SSE-KMS put to the real text bucket with each tenant's own key, accepted by the adapter, read back, deleted | PASSED |
| Identity quota for the expected tenant count | NOT YET RUN |

The isolation matrix covers: tenant B denied get, put, delete, and list on tenant A's prefixes; `data-readiness` denied every action on the
raw bucket and every write and delete on the text bucket; a list of a whole bucket denied; the dedicated tenant limited to its own pair and
denied on the shared buckets; and a `GetObject` of a missing own key answered with 404 (not found) for `data-readiness`.

## Finding and fix

The first Python run failed `operations[shared]` and `operations[dedicated]`: a `GetObject` of a text key that does not exist raised
`StorageAccessDenied` instead of `ObjectMissing`. AWS S3 answers a missing key with 403 instead of 404 when the caller may not list the
prefix, and the `data-readiness` policy had no list right. On AWS every missing text object would have been dead-lettered as an access
denial with a false `storage.access-denied` audit event. Garage and SeaweedFS answer 404 either way, so CI could not show it.

Fix (decided by the user, option A): the `data-readiness` policy also allows `s3:ListBucket` on its text bucket with `StringLike` on
`s3:prefix` equal to `<tenantId>/text/*`. It still has no write or delete, nothing on the raw bucket, and no list of the whole bucket or of
another tenant's prefix. Requirement 3.18, the design's production policies, `modules/tenant-policy`, its tests, and this document's
provisioning list were updated. Both suites and the isolation matrix were rerun and passed.

## Teardown

The buckets were emptied and destroyed, the test identities deleted, the KMS aliases deleted, and the keys scheduled for deletion (7-day
minimum window). The sandbox account holds no AutoReliance resource afterwards apart from the keys pending deletion.

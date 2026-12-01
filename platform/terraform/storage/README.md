# Object-store provisioning (`platform/terraform/storage`, task 1.8)

Exactly two shared buckets per environment, `autoreliance-raw-{env}` and `autoreliance-text-{env}` (ADR-018). Tenants are key prefixes (`{tenantId}/raw/...`, `{tenantId}/text/...`), never buckets. Phase 1 applies `dev` and `staging`; `prod` is defined and not applied.

- Public access blocked, bucket owner enforced, no versioning, no Object Lock.
- No bucket default encryption here: the adapter sends the tenant's SSE-KMS key on every put (ADR-015).
- Dedicated per-tenant buckets are an opt-in exception with their own module (task 7.12). Nothing here creates one.

```
terraform init
terraform plan  -var-file=environments/staging.tfvars
terraform apply -var-file=environments/staging.tfvars     # dev and staging only in Phase 1
```

Credentials come from the operator's environment (AWS SDK default chain). The provider validates them. No state backend is configured yet; configure one before the first apply.

## Tenant policies (`modules/tenant-policy`)

Provisioning renders the policies per tenant from the tenant registry. The module creates no resource. Outputs:

| Output | Content |
|---|---|
| `aws_iam_policy["legacy-integration"]` | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` on `autoreliance-raw-{env}/{tenantId}/raw/*` and `autoreliance-text-{env}/{tenantId}/text/*`; `s3:ListBucket` on each bucket with `StringLike` `s3:prefix` = `{tenantId}/raw/*` or `{tenantId}/text/*` |
| `aws_iam_policy["data-readiness"]` | `s3:GetObject` on `autoreliance-text-{env}/{tenantId}/text/*` only: no raw bucket, no list, write, or delete |
| `ceph_bucket_policy_statements[...]` | The same statements with principal `arn:aws:iam:::user/{tenantId}-{context}`, merged into the Ceph RGW bucket policy of each shared bucket |
| `vault_credential_paths[...]` | `kv/tenants/{tenantId}/storage/{context}`, where provisioning writes the tenant's static keys (Phase 1; short-lived credentials are Phase 2) |

## Tests

`python -m unittest discover -s platform/terraform/storage/tests -v` (CI: `.github/workflows/terraform.yml`) runs:
- `terraform validate` and offline plan snapshots for each environment, with placeholder credentials, `-refresh=false`, and a test-only provider override;
- the rendered policies for two fictional tenants;
- a local evaluation of those policies (tenant B denied on tenant A's objects; `data-readiness` denied on every raw object and any write);
- repository and secret scans.

Local Windows note: an antivirus that intercepts TLS on localhost (for example Norton Web/Mail Shield) breaks the handshake between Terraform and its provider plugin ("x509: certificate signed by unknown authority"). Run the tests in the pinned `python:3.12.16-slim` image with the Linux Terraform and provider binaries (`TERRAFORM`, `TF_PLUGIN_DIR`).

## Pre-production check (not run in CI)

Before production, simulate the rendered policies against the real account. For AWS S3, use the IAM policy simulator (`SimulateCustomPolicy`). For Ceph RGW, use the RGW policy check. Confirm:
- tenant B's credential is denied `GetObject`, `PutObject`, `DeleteObject` and `ListBucket` on tenant A's prefixes;
- the `data-readiness` credential is denied every action on the raw bucket and every write on the text bucket.

The local evaluator in the tests stands in for this until an account exists. It is not release evidence.

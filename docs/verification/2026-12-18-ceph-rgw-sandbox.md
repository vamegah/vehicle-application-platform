# Ceph RGW pre-production storage check on a sandbox cluster (2026-12-18)

Open item 5 (Ceph half) and item 7. Run by the agent at the user's request on a throwaway single-node Ceph cluster in the AutoReliance sandbox
AWS account (an AWS Organizations member account that holds nothing else; its ID is kept out of the repository), region `us-east-1`. Every
tenant, key, and object was fictional. Nothing ran in CI. The VM, its disks, its Vault, and every credential were destroyed afterwards.

This is evidence for the Ceph RGW column of the pre-production checklist (`docs/storage-conformance.md`). It is not a production run:
repeat it against the production Ceph cluster before the first production deployment.

## Setup

| Item | Value |
|---|---|
| VM | Ubuntu 24.04 (`ami-0a084a1652a5603a3`), `t3.xlarge`, encrypted gp3 disks, IMDSv2, SSH from one IP only, 4-hour self-stop with terminate on shutdown |
| Ceph | Tentacle 20.2.5, `quay.io/ceph/ceph@sha256:4337ac8ac81d40df136e5eac92ca53bb52360a5e039f3d1f7935e729eb5ef42c` (every daemon on this digest); `cephadm` 20.2.5, SHA-256 `4cc603527d44ad8e753e1ed8a8e65cdcc05584fed74d1407425e0ae17ae13f55` |
| Cluster | 1 mon, 1 mgr, 1 OSD on a 30 GB disk, every pool size 1 |
| RGW | HTTPS on port 8443, certificate for `localhost` from a temporary sandbox CA whose key never left the VM |
| SSE-KMS | Vault dev server (the compose pin, `hashicorp/vault:2.2.2@sha256:dfa48c…`) on loopback, Transit keys `autoreliance-<tenantId>`, RGW with a token that has the Ceph documentation's Transit policy |
| Policies | bucket policies built from the `ceph_bucket_policy_statements` output of `modules/tenant-policy` for tenants A and B (shared) and D (dedicated), with RGW users as principals, plus the two over-broad negative fixtures |
| Toolchain | the suites ran on the VM: OpenJDK 21.0.13 (Ubuntu), Maven 3.9.16 (SHA-512 from the ledger), Python 3.12.3 (Ubuntu) with the pinned packages. CI uses Temurin and Python 3.12.16 |

The suites ran on the VM, not on the operator's Windows machine, because the antivirus there re-signs self-signed upstream certificates with
an untrusted root (decided by the user, option B).

## Results

| Check | Result |
|---|---|
| Java conformance suite (`StorageConformanceExternalTest`), shared and dedicated layouts, both negative fixtures | PASSED, 18 checks (1 not applicable: the Garage-only gap test) |
| Python conformance suite (`test_storage_conformance_external.py`), same scope | PASSED, 18 checks (1 not applicable) |
| `VaultTransitKeyVerifier` against Vault: each tenant's own key accepted; another tenant's key and an unknown key refused | PASSED |
| `prod` encryption guard with `storage.encryption.kms.provider=vault-transit`; refusal when tenant B points at tenant A's key | PASSED |
| SSE-KMS put through the adapter to RGW with the tenant's Transit key: RGW answers `aws:kms` and the key name, the adapter accepts, read back, deleted | PASSED (`CephSandboxEncryptionTest`) |
| Identity quota for the expected tenant count | NOT YET RUN |

Every object the runs wrote was deleted; the four buckets were empty at the end.

## Findings (RGW deployment configuration; no code change)

1. `rgw crypt vault prefix = /v1/transit` is required. Without it RGW builds the wrong Vault URL and every SSE-KMS put fails with 500
   ("Request to Vault failed with error -2200").
2. `rgw crypt vault secret engine = transit compat=0` for new installs, so RGW uses only the new Transit engine and its token needs no
   `transit/export/encryption-key` read.
3. RGW refuses a Vault token file that is readable by others (mode looser than 0740); it must be owned by the RGW user.
4. A single-host cephadm cluster reports stray-daemon and too-few-OSD health warnings; they do not affect the checks.

`docs/storage-conformance.md` (Ceph RGW SSE-KMS section) now lists the first three as required RGW settings.

## Teardown

The instance was terminated (its disks, Vault, sandbox CA, and RGW credentials with it), and the security group and key pair were deleted.
No AutoReliance EC2 resource, volume, or bucket remains in the sandbox account. The sandbox CA was never added to any trust store outside the VM.

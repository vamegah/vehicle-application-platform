# Per-tenant storage policies (task 1.8, ADR-018). Renders, and never applies, the policy documents that tenant
# provisioning attaches for one tenant from the tenant registry. It creates no resource and no bucket: a tenant in
# the `shared` layout gets only key prefixes in the two shared buckets.
#
#   legacy-integration: Get/Put/Delete on {tenantId}/raw/* and {tenantId}/text/*, ListBucket on each bucket only for
#                       its own prefix (StringLike s3:prefix).
#   data-readiness:     GetObject on {tenantId}/text/*, and ListBucket on the text bucket only for {tenantId}/text/*
#                       (StringLike s3:prefix). No statement names the raw bucket; no write or delete action. The
#                       list right exists because AWS S3 answers a GetObject of a missing key with 403 instead of 404
#                       when the caller may not list, so without it a missing text object would look like an access
#                       denial (found against real S3 and decided by the user on 2026-12-17).
#
# AWS S3: an IAM identity policy per tenant and context (attached to that tenant's user or role).
# Ceph RGW: the equivalent bucket-policy statements, with the tenant's RGW user as principal, merged into the policy
# of each shared bucket. Credentials are static keys in Vault at kv/tenants/<tenantId>/storage/<context> (Phase 1).

terraform {
  required_version = "= 1.17.2"
}

variable "environment" {
  type = string
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging, or prod."
  }
}

variable "tenant_id" {
  description = "Tenant UUID from the tenant registry."
  type        = string
  validation {
    condition     = can(regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", var.tenant_id))
    error_message = "tenant_id must be a lowercase UUID."
  }
}

variable "bucket_suffix" {
  description = "Empty for the two shared buckets. modules/dedicated-bucket passes -<tenantId> for the tenant's dedicated pair."
  type        = string
  default     = ""
  validation {
    condition     = var.bucket_suffix == "" || var.bucket_suffix == "-${var.tenant_id}"
    error_message = "bucket_suffix must be empty or -<tenant_id>."
  }
}
variable "ceph_user_arn_prefix" {
  description = "ARN prefix of RGW users; the user id is <tenantId>-<context>."
  type        = string
  default     = "arn:aws:iam:::user/"
}

locals {
  raw_bucket  = "autoreliance-raw-${var.environment}${var.bucket_suffix}"
  text_bucket = "autoreliance-text-${var.environment}${var.bucket_suffix}"
  raw_prefix  = "${var.tenant_id}/raw/"
  text_prefix = "${var.tenant_id}/text/"

  legacy_integration_statements = [
    {
      Sid      = "ObjectsInOwnPrefixes"
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
      Resource = ["arn:aws:s3:::${local.raw_bucket}/${local.raw_prefix}*", "arn:aws:s3:::${local.text_bucket}/${local.text_prefix}*"]
    },
    {
      Sid       = "ListOwnRawPrefix"
      Effect    = "Allow"
      Action    = ["s3:ListBucket"]
      Resource  = ["arn:aws:s3:::${local.raw_bucket}"]
      Condition = { StringLike = { "s3:prefix" = ["${local.raw_prefix}*"] } }
    },
    {
      Sid       = "ListOwnTextPrefix"
      Effect    = "Allow"
      Action    = ["s3:ListBucket"]
      Resource  = ["arn:aws:s3:::${local.text_bucket}"]
      Condition = { StringLike = { "s3:prefix" = ["${local.text_prefix}*"] } }
    },
  ]

  data_readiness_statements = [
    {
      Sid      = "ReadOwnText"
      Effect   = "Allow"
      Action   = ["s3:GetObject"]
      Resource = ["arn:aws:s3:::${local.text_bucket}/${local.text_prefix}*"]
    },
    {
      Sid       = "ListOwnTextPrefix"
      Effect    = "Allow"
      Action    = ["s3:ListBucket"]
      Resource  = ["arn:aws:s3:::${local.text_bucket}"]
      Condition = { StringLike = { "s3:prefix" = ["${local.text_prefix}*"] } }
    },
  ]

  principal = {
    legacy-integration = "${var.ceph_user_arn_prefix}${var.tenant_id}-legacy-integration"
    data-readiness     = "${var.ceph_user_arn_prefix}${var.tenant_id}-data-readiness"
  }
}

output "aws_iam_policy" {
  description = "IAM identity policy JSON per context for this tenant."
  value = {
    legacy-integration = jsonencode({ Version = "2012-10-17", Statement = local.legacy_integration_statements })
    data-readiness     = jsonencode({ Version = "2012-10-17", Statement = local.data_readiness_statements })
  }
}

output "ceph_bucket_policy_statements" {
  description = "Ceph RGW bucket-policy statements per context, JSON lists to merge into the shared bucket policies."
  value = {
    legacy-integration = jsonencode([for s in local.legacy_integration_statements : merge(s, { Principal = { AWS = [local.principal["legacy-integration"]] } })])
    data-readiness     = jsonencode([for s in local.data_readiness_statements : merge(s, { Principal = { AWS = [local.principal["data-readiness"]] } })])
  }
}

output "vault_credential_paths" {
  description = "Where provisioning writes this tenant's static keys (Phase 1)."
  value = {
    legacy-integration = "kv/tenants/${var.tenant_id}/storage/legacy-integration"
    data-readiness     = "kv/tenants/${var.tenant_id}/storage/data-readiness"
  }
}

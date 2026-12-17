# Dedicated bucket pair for one tenant (task 7.12 exception path, ADR-018, ADR-021). OPT-IN: no configuration in this repository calls
# this module by default, and nothing selects `dedicated` implicitly. An operator applies it only after the platform owner approved the
# exception and committed the decision record docs/decisions/DEC-YYYY-MM-DD-<slug>.md (docs/storage-conformance.md). Phase 1 defines
# and tests it; it is applied for no tenant, and only at onboarding, for a tenant with no stored objects.
#
# Creates exactly two buckets, autoreliance-raw-{env}-{tenantId} and autoreliance-text-{env}-{tenantId}, with the settings of the shared
# buckets (public access blocked, bucket owner enforced, no force_destroy, no bucket default encryption: the adapter sends the tenant's
# SSE-KMS key on every put, ADR-015). Keys keep the shared form {tenantId}/{role}/documents/..., so only the bucket name differs. The
# policies come from modules/tenant-policy with the dedicated bucket names; the key prefixes stay in the resources so that the same
# adapter checks and the same policy shape serve both layouts.
#
# Versioning and Object Lock are off. They are on only when `retention_profile` is true, which is allowed only for the reason
# `retention-profile` (Object Lock can be enabled at bucket creation and is the one setting a key prefix cannot express). No default
# retention rule is set here: the retention period is a per-tenant contract term and belongs in the decision record.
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
variable "reason" {
  description = "Why the tenant gets a dedicated pair (the storage.layout.reason value)."
  type        = string
  validation {
    condition     = contains(["physical-isolation", "cost-allocation", "retention-profile"], var.reason)
    error_message = "reason must be physical-isolation, cost-allocation, or retention-profile."
  }
}
variable "approval_ref" {
  description = "Decision record ID, DEC-YYYY-MM-DD-<slug> (the storage.layout.approval-ref value)."
  type        = string
  validation {
    condition     = can(regex("^DEC-[0-9]{4}-[0-9]{2}-[0-9]{2}-[a-z0-9]+(-[a-z0-9]+)*$", var.approval_ref))
    error_message = "approval_ref must look like DEC-2026-12-17-<slug>."
  }
}
variable "approved_at" {
  description = "Approval date or timestamp with an offset (the storage.layout.approved-at value)."
  type        = string
  validation {
    condition     = can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}(T[0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2}))?$", var.approved_at))
    error_message = "approved_at must be an ISO-8601 date or a timestamp with an offset."
  }
}
variable "retention_profile" {
  description = "Enable versioning and Object Lock. Allowed only when reason is retention-profile."
  type        = bool
  default     = false
  validation {
    condition     = !var.retention_profile || var.reason == "retention-profile"
    error_message = "retention_profile may be true only when reason is retention-profile."
  }
}
variable "ceph_user_arn_prefix" {
  description = "ARN prefix of RGW users; the user id is <tenantId>-<context>."
  type        = string
  default     = "arn:aws:iam:::user/"
}
locals {
  buckets = {
    raw  = "autoreliance-raw-${var.environment}-${var.tenant_id}"
    text = "autoreliance-text-${var.environment}-${var.tenant_id}"
  }
  locked = var.retention_profile ? local.buckets : {}
}
module "policy" {
  source               = "../tenant-policy"
  environment          = var.environment
  tenant_id            = var.tenant_id
  bucket_suffix        = "-${var.tenant_id}"
  ceph_user_arn_prefix = var.ceph_user_arn_prefix
}
resource "aws_s3_bucket" "dedicated" {
  for_each      = local.buckets
  bucket        = each.value
  force_destroy = false
  # Object Lock can only be switched on when the bucket is created.
  object_lock_enabled = var.retention_profile
  tags = {
    "autoreliance:content"      = each.key
    "autoreliance:layout"       = "dedicated"
    "autoreliance:tenant-id"    = var.tenant_id
    "autoreliance:reason"       = var.reason
    "autoreliance:approval-ref" = var.approval_ref
  }
  lifecycle {
    precondition {
      condition     = length(each.value) <= 63
      error_message = "A dedicated bucket name must be at most 63 characters (the S3 limit)."
    }
  }
}
resource "aws_s3_bucket_public_access_block" "dedicated" {
  for_each                = aws_s3_bucket.dedicated
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_ownership_controls" "dedicated" {
  for_each = aws_s3_bucket.dedicated
  bucket   = each.value.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}
resource "aws_s3_bucket_versioning" "dedicated" {
  for_each = local.locked
  bucket   = aws_s3_bucket.dedicated[each.key].id
  versioning_configuration {
    status = "Enabled"
  }
}
resource "aws_s3_bucket_object_lock_configuration" "dedicated" {
  for_each            = local.locked
  bucket              = aws_s3_bucket.dedicated[each.key].id
  object_lock_enabled = "Enabled"
  depends_on          = [aws_s3_bucket_versioning.dedicated]
}
output "bucket_names" {
  description = "The tenant's dedicated raw and text buckets."
  value       = local.buckets
}
output "aws_iam_policy" {
  description = "IAM identity policy JSON per context, on the dedicated buckets."
  value       = module.policy.aws_iam_policy
}
output "ceph_bucket_policy_statements" {
  description = "Ceph RGW bucket-policy statements per context, to merge into the dedicated buckets' policies."
  value       = module.policy.ceph_bucket_policy_statements
}
output "vault_credential_paths" {
  description = "Where provisioning writes this tenant's static keys (Phase 1)."
  value       = module.policy.vault_credential_paths
}

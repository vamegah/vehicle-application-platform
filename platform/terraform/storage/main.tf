# Production object-store provisioning (task 1.8, ADR-012, ADR-014, ADR-015, ADR-018).
#
# Exactly two shared buckets per environment: autoreliance-raw-{env} (original PDFs; read and written only by
# legacy-integration) and autoreliance-text-{env} (extracted text; written by legacy-integration, read by
# data-readiness). Tenants are key prefixes ({tenantId}/raw/..., {tenantId}/text/...), never buckets: a tenant in
# the `shared` layout adds no bucket. Tenant isolation is the prefix-scoped IAM policy per tenant and context,
# rendered by modules/tenant-policy at onboarding; the adapter tenant-prefix check is defence in depth.
#
# Phase 1: public access blocked, no versioning, no Object Lock, and no bucket default encryption configured here:
# the adapter sends the tenant's SSE-KMS key on every put (ADR-015). Dedicated buckets per tenant are an opt-in
# exception with their own module (task 7.12); this configuration never creates one.

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      "autoreliance:environment" = var.environment
      "autoreliance:managed-by"  = "terraform/platform/storage"
    }
  }
}

locals {
  buckets = {
    raw  = "autoreliance-raw-${var.environment}"
    text = "autoreliance-text-${var.environment}"
  }
}

resource "aws_s3_bucket" "shared" {
  for_each = local.buckets

  bucket        = each.value
  force_destroy = false

  tags = {
    "autoreliance:content" = each.key
  }
}

resource "aws_s3_bucket_public_access_block" "shared" {
  for_each = aws_s3_bucket.shared

  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "shared" {
  for_each = aws_s3_bucket.shared

  bucket = each.value.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

output "bucket_names" {
  description = "The two shared buckets of this environment."
  value       = { for k, b in aws_s3_bucket.shared : k => b.bucket }
}

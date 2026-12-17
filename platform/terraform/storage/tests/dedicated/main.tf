# Test root for modules/dedicated-bucket (open item 5, AWS half). Plans only; nothing is applied and nothing contacts AWS
# (test_storage.py plans with placeholder credentials, -refresh=false, and a test-only provider override). Tenant A takes the
# variables so the tests can pass bad values; tenant B is the retention-profile case. Fictional seed tenants.
terraform {
  required_version = "= 1.17.2"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.74.0"
    }
  }
}
provider "aws" {
  region = "us-east-1"
}
variable "environment" {
  type    = string
  default = "staging"
}
variable "reason" {
  type    = string
  default = "physical-isolation"
}
variable "approval_ref" {
  type    = string
  default = "DEC-2026-12-17-example-tenant-a"
}
variable "approved_at" {
  type    = string
  default = "2026-12-17"
}
variable "retention_profile" {
  type    = bool
  default = false
}
variable "tenant_id" {
  type    = string
  default = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
}
module "tenant_a" {
  source            = "../../modules/dedicated-bucket"
  environment       = var.environment
  tenant_id         = var.tenant_id
  reason            = var.reason
  approval_ref      = var.approval_ref
  approved_at       = var.approved_at
  retention_profile = var.retention_profile
}
module "tenant_b" {
  source            = "../../modules/dedicated-bucket"
  environment       = var.environment
  tenant_id         = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
  reason            = "retention-profile"
  approval_ref      = "DEC-2026-12-17-example-tenant-b"
  approved_at       = "2026-12-17T09:30:00+01:00"
  retention_profile = true
}
output "tenant_a" {
  value = { buckets = module.tenant_a.bucket_names, aws = module.tenant_a.aws_iam_policy, ceph = module.tenant_a.ceph_bucket_policy_statements, vault = module.tenant_a.vault_credential_paths }
}
output "tenant_b" {
  value = { buckets = module.tenant_b.bucket_names, aws = module.tenant_b.aws_iam_policy, ceph = module.tenant_b.ceph_bucket_policy_statements, vault = module.tenant_b.vault_credential_paths }
}

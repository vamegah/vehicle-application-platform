# Test root (task 1.8): renders the tenant policies for the two fictional seed tenants. No provider, no resource;
# `terraform apply` here only evaluates outputs. Used by platform/terraform/storage/tests/test_storage.py.
terraform {
  required_version = "= 1.17.2"
}

variable "environment" {
  type    = string
  default = "staging"
}

module "tenant_a" {
  source      = "../../modules/tenant-policy"
  environment = var.environment
  tenant_id   = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
}

module "tenant_b" {
  source      = "../../modules/tenant-policy"
  environment = var.environment
  tenant_id   = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910"
}

output "tenant_a" {
  value = { aws = module.tenant_a.aws_iam_policy, ceph = module.tenant_a.ceph_bucket_policy_statements, vault = module.tenant_a.vault_credential_paths }
}

output "tenant_b" {
  value = { aws = module.tenant_b.aws_iam_policy, ceph = module.tenant_b.ceph_bucket_policy_statements, vault = module.tenant_b.vault_credential_paths }
}

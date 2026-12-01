# Exact pins from DEPENDENCIES.lock.md (task 1.4): Terraform CLI 1.17.2 and the hashicorp/aws provider 6.74.0.
terraform {
  required_version = "= 1.17.2"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.74.0"
    }
  }
}

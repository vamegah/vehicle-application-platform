variable "environment" {
  description = "Environment name. Phase 1 applies dev and staging; prod is defined and not applied."
  type        = string

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging, or prod."
  }
}

variable "region" {
  description = "AWS region of the two shared buckets."
  type        = string
}

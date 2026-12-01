# terraform

Production infrastructure as code, using the Terraform CLI and the `hashicorp/aws` provider pinned in `DEPENDENCIES.lock.md`. `storage/` holds the object-store provisioning (task 1.8): two shared buckets per environment and the per-tenant policy module; see `storage/README.md`.

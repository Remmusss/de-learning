variable "name" {
  type = string
}

variable "github_repo" {
  type        = string
  description = "owner/repo allowed to assume the CI roles"
}

variable "github_environment" {
  type    = string
  default = "dev"
}

variable "create_oidc_provider" {
  type        = bool
  default     = true
  description = "Set false when the account already has the GitHub OIDC provider."
}

variable "state_bucket" {
  type = string
}

variable "state_kms_key_arn" {
  type = string
}

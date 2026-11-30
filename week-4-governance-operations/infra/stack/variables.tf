variable "region" {
  type    = string
  default = "ap-southeast-1"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "github_repo" {
  type = string
}

variable "state_bucket" {
  type = string
}

variable "state_kms_key_arn" {
  type = string
}

variable "enable_lakeformation" {
  type        = bool
  default     = false
  description = "Lake Formation data lake settings are account-wide; enable only in an account dedicated to this project."
}

variable "create_github_oidc_provider" {
  type    = bool
  default = true
}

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

variable "enable_redshift" {
  type    = bool
  default = false
}

variable "enable_mwaa" {
  type        = bool
  default     = false
  description = "MWAA workers need outbound internet: set enable_nat = true in the week-1 stack first."
}

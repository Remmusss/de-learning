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
  type        = string
  description = "Bucket that holds the week-1 state, read through terraform_remote_state."
}

variable "deletion_protection" {
  type    = bool
  default = false
}

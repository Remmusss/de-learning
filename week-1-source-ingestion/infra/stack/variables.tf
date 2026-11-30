variable "region" {
  type    = string
  default = "ap-southeast-1"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "vpc_cidr" {
  type    = string
  default = "10.20.0.0/16"
}

variable "image_tag" {
  type        = string
  description = "shop-api image tag in ECR, set by CI to the git SHA"
}

variable "alert_email" {
  type = string
}

variable "github_repo" {
  type = string
}

variable "monthly_budget_usd" {
  type    = number
  default = 40
}

variable "force_destroy" {
  type    = bool
  default = true
}

variable "deletion_protection" {
  type    = bool
  default = false
}

variable "enable_nat" {
  type        = bool
  default     = false
  description = "Only needed from week 3 when MWAA workers run in private subnets."
}

variable "enable_cdc" {
  type    = bool
  default = true
}

variable "create_dms_service_roles" {
  type    = bool
  default = true
}

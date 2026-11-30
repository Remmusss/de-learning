variable "name" {
  type = string
}

variable "enabled" {
  type = bool
}

variable "create_dms_service_roles" {
  type        = bool
  default     = true
  description = "Create the account-wide dms-vpc-role and dms-cloudwatch-logs-role. Set false if they already exist."
}

variable "start_replication" {
  type    = bool
  default = true
}

variable "max_capacity_units" {
  type    = number
  default = 2
}

variable "kms_key_arn" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "db_security_group_id" {
  type = string
}

variable "db_secret_arn" {
  type = string
}

variable "db_name" {
  type = string
}

variable "landing_bucket_name" {
  type = string
}

variable "landing_bucket_arn" {
  type = string
}

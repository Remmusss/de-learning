variable "name" {
  type = string
}

variable "cidr" {
  type = string
}

variable "az_count" {
  type    = number
  default = 2
}

variable "enable_nat" {
  type        = bool
  default     = false
  description = "Single NAT gateway; only needed by MWAA workers in private subnets."
}

variable "kms_key_arn" {
  type = string
}

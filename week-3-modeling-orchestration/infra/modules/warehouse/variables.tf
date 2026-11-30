variable "name" {
  type = string
}

variable "enabled" {
  type = bool
}

variable "kms_key_arn" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "vpc_cidr" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "lake_bucket_arn" {
  type = string
}

variable "max_rpu_hours_per_day" {
  type    = number
  default = 8
}

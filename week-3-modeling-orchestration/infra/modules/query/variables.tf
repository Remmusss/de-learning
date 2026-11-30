variable "name" {
  type = string
}

variable "kms_key_arn" {
  type = string
}

variable "lake_bucket_arn" {
  type = string
}

variable "athena_results_bucket_name" {
  type = string
}

variable "athena_results_bucket_arn" {
  type = string
}

variable "api_task_role_name" {
  type = string
}

variable "bytes_scanned_cutoff" {
  type    = number
  default = 10737418240
}

variable "name" {
  type = string
}

variable "enabled" {
  type        = bool
  description = "Lake Formation data lake settings are account-wide; enable only in an account dedicated to this project."
}

variable "extra_admin_arns" {
  type    = list(string)
  default = []
}

variable "kms_key_arn" {
  type = string
}

variable "lake_bucket_arn" {
  type = string
}

variable "glue_databases" {
  type = map(object({ name = string, arn = string }))
}

variable "athena_workgroup_arn" {
  type = string
}

variable "athena_results_bucket_arn" {
  type = string
}

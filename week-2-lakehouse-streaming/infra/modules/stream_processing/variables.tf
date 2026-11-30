variable "name" {
  type = string
}

variable "kms_key_arn" {
  type = string
}

variable "glue_databases" {
  type = map(object({ name = string, arn = string }))
}

variable "warehouse_uri" {
  type = string
}

variable "lake_bucket_arn" {
  type = string
}

variable "landing_bucket_arn" {
  type = string
}

variable "lambda_source_file" {
  type = string
}

variable "lambda_reserved_concurrency" {
  type    = number
  default = 5
}

variable "deletion_protection" {
  type    = bool
  default = false
}

variable "stream_arn" {
  type = string
}

variable "api_task_role_name" {
  type = string
}

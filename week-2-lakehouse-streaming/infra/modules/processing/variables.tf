variable "name" {
  type = string
}

variable "emr_release" {
  type    = string
  default = "emr-7.5.0"
}

variable "kms_key_arn" {
  type = string
}

variable "lake_bucket_arn" {
  type = string
}

variable "landing_bucket_arn" {
  type = string
}

variable "artifacts_bucket_name" {
  type = string
}

variable "artifacts_bucket_arn" {
  type = string
}

variable "glue_databases" {
  type = map(object({ name = string, arn = string }))
}

variable "pipelines_src_dir" {
  type = string
}

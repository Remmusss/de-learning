variable "name" {
  type = string
}

variable "enabled" {
  type = bool
}

variable "airflow_version" {
  type    = string
  default = "3.0.6"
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

variable "artifacts_bucket_name" {
  type = string
}

variable "artifacts_bucket_arn" {
  type = string
}

variable "artifacts_uri" {
  type = string
}

variable "checkpoint_root" {
  type = string
}

variable "lake_bucket_arn" {
  type = string
}

variable "landing_bucket_name" {
  type = string
}

variable "warehouse_uri" {
  type = string
}

variable "athena_workgroup" {
  type = string
}

variable "athena_workgroup_arn" {
  type = string
}

variable "athena_results_bucket_name" {
  type = string
}

variable "athena_results_bucket_arn" {
  type = string
}

variable "emr_application_id" {
  type = string
}

variable "emr_job_role_arn" {
  type = string
}

variable "db_secret_arn" {
  type = string
}

variable "dags_dir" {
  type = string
}

variable "pipelines_src_dir" {
  type = string
}

variable "dbt_project_dir" {
  type = string
}

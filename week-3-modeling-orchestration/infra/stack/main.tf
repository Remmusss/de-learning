locals {
  week_root = abspath("${path.root}/../..")
  repo_root = abspath("${path.root}/../../..")
}

module "query" {
  source                     = "../modules/query"
  name                       = local.name
  kms_key_arn                = local.kms
  lake_bucket_arn            = local.bucket["lakehouse"].arn
  athena_results_bucket_name = local.bucket["athena-results"].name
  athena_results_bucket_arn  = local.bucket["athena-results"].arn
  api_task_role_name         = local.week1.api_task_role_name
}

module "warehouse" {
  source             = "../modules/warehouse"
  name               = local.name
  enabled            = var.enable_redshift
  kms_key_arn        = local.kms
  vpc_id             = local.week1.vpc_id
  vpc_cidr           = local.week1.vpc_cidr
  private_subnet_ids = local.week1.private_subnet_ids
  lake_bucket_arn    = local.bucket["lakehouse"].arn
}

module "orchestration" {
  source                     = "../modules/orchestration"
  name                       = local.name
  enabled                    = var.enable_mwaa
  kms_key_arn                = local.kms
  vpc_id                     = local.week1.vpc_id
  private_subnet_ids         = local.week1.private_subnet_ids
  artifacts_bucket_name      = local.bucket["artifacts"].name
  artifacts_bucket_arn       = local.bucket["artifacts"].arn
  artifacts_uri              = local.week2.artifacts_uri
  checkpoint_root            = local.week2.checkpoint_root
  lake_bucket_arn            = local.bucket["lakehouse"].arn
  landing_bucket_name        = local.bucket["landing"].name
  warehouse_uri              = local.week1.warehouse_uri
  athena_workgroup           = module.query.workgroup
  athena_workgroup_arn       = module.query.workgroup_arn
  athena_results_bucket_name = local.bucket["athena-results"].name
  athena_results_bucket_arn  = local.bucket["athena-results"].arn
  emr_application_id         = local.week2.emr_application_id
  emr_job_role_arn           = local.week2.emr_job_role_arn
  db_secret_arn              = local.week1.db_secret_arn
  dags_dir                   = "${local.week_root}/dags"
  pipelines_src_dir          = "${local.repo_root}/week-2-lakehouse-streaming/pipelines/src"
  dbt_project_dir            = "${local.week_root}/dbt/ecom"
}

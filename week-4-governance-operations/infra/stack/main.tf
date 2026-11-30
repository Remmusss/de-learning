locals {
  week_root = abspath("${path.root}/../..")
}

module "governance" {
  source                    = "../modules/governance"
  name                      = local.name
  enabled                   = var.enable_lakeformation
  kms_key_arn               = local.kms
  lake_bucket_arn           = local.bucket["lakehouse"].arn
  glue_databases            = local.week2.glue_databases
  athena_workgroup_arn      = local.week3.athena_workgroup_arn
  athena_results_bucket_arn = local.bucket["athena-results"].arn
}

module "observability" {
  source                  = "../modules/observability"
  name                    = local.name
  alerts_topic_arn        = local.week1.alerts_topic_arn
  alb_arn_suffix          = local.week1.alb_arn_suffix
  target_group_arn_suffix = local.week1.target_group_arn_suffix
  db_instance_id          = local.week1.db_instance_id
  ecs_cluster_name        = local.week1.ecs_cluster
  ecs_service_name        = local.week1.ecs_service
  stream_name             = local.week1.stream_name
  firehose_name           = local.week2.firehose_name
  lambda_function_name    = local.week2.lambda_function_name
  lambda_dlq_name         = local.week2.lambda_dlq_name
}

module "activation_deploy" {
  source                = "../modules/activation_deploy"
  artifacts_bucket_name = local.bucket["artifacts"].name
  kms_key_arn           = local.kms
  dags_dir              = "${local.week_root}/dags"
  activation_src_dir    = "${local.week_root}/activation/src"
}

module "cicd" {
  source               = "../modules/cicd"
  name                 = local.name
  github_repo          = var.github_repo
  github_environment   = var.environment
  create_oidc_provider = var.create_github_oidc_provider
  state_bucket         = var.state_bucket
  state_kms_key_arn    = var.state_kms_key_arn
}

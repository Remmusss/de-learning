locals {
  week_root = abspath("${path.root}/../..")
}

module "lakehouse" {
  source        = "../modules/lakehouse"
  name          = local.name
  warehouse_uri = local.week1.warehouse_uri
}

module "stream_processing" {
  source              = "../modules/stream_processing"
  name                = local.name
  kms_key_arn         = local.kms
  stream_arn          = local.week1.stream_arn
  api_task_role_name  = local.week1.api_task_role_name
  glue_databases      = module.lakehouse.glue_databases
  warehouse_uri       = local.week1.warehouse_uri
  lake_bucket_arn     = local.bucket["lakehouse"].arn
  landing_bucket_arn  = local.bucket["landing"].arn
  lambda_source_file  = "${local.week_root}/pipelines/lambda/realtime_kpi/handler.py"
  deletion_protection = var.deletion_protection
}

module "processing" {
  source                = "../modules/processing"
  name                  = local.name
  kms_key_arn           = local.kms
  lake_bucket_arn       = local.bucket["lakehouse"].arn
  landing_bucket_arn    = local.bucket["landing"].arn
  artifacts_bucket_name = local.bucket["artifacts"].name
  artifacts_bucket_arn  = local.bucket["artifacts"].arn
  glue_databases        = module.lakehouse.glue_databases
  pipelines_src_dir     = "${local.week_root}/pipelines/src"
}

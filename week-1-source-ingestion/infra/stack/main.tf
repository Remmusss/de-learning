locals {
  name      = "ecom-dp"
  week_root = abspath("${path.root}/../..")
}

module "security" {
  source = "../modules/security"
  name   = local.name
}

module "network" {
  source      = "../modules/network"
  name        = local.name
  cidr        = var.vpc_cidr
  enable_nat  = var.enable_nat
  kms_key_arn = module.security.kms_key_arn
}

module "data_lake" {
  source        = "../modules/data_lake"
  name          = local.name
  kms_key_arn   = module.security.kms_key_arn
  force_destroy = var.force_destroy
}

module "alerts" {
  source             = "../modules/alerts"
  name               = local.name
  kms_key_arn        = module.security.kms_key_arn
  alert_email        = var.alert_email
  monthly_budget_usd = var.monthly_budget_usd
}

module "ingestion" {
  source                  = "../modules/ingestion"
  name                    = local.name
  kms_key_arn             = module.security.kms_key_arn
  clickstream_schema_path = "${local.week_root}/contracts/clickstream_event.avsc"
}

module "source_app" {
  source              = "../modules/source_app"
  name                = local.name
  kms_key_arn         = module.security.kms_key_arn
  vpc_id              = module.network.vpc_id
  public_subnet_ids   = module.network.public_subnet_ids
  private_subnet_ids  = module.network.private_subnet_ids
  logs_bucket_name    = module.data_lake.logs_bucket_name
  image_tag           = var.image_tag
  deletion_protection = var.deletion_protection
  force_destroy       = var.force_destroy
  kinesis_stream_arn  = module.ingestion.stream_arn
}

module "cdc" {
  source                   = "../modules/cdc"
  name                     = local.name
  enabled                  = var.enable_cdc
  create_dms_service_roles = var.create_dms_service_roles
  kms_key_arn              = module.security.kms_key_arn
  vpc_id                   = module.network.vpc_id
  private_subnet_ids       = module.network.private_subnet_ids
  db_security_group_id     = module.source_app.db_security_group_id
  db_secret_arn            = module.source_app.db_secret_arn
  db_name                  = module.source_app.db_name
  landing_bucket_name      = module.data_lake.buckets["landing"].name
  landing_bucket_arn       = module.data_lake.buckets["landing"].arn
}

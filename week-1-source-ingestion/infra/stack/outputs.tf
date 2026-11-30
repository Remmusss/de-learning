output "name" {
  value = local.name
}

output "kms_key_arn" {
  value = module.security.kms_key_arn
}

output "alerts_topic_arn" {
  value = module.alerts.topic_arn
}

output "vpc_id" {
  value = module.network.vpc_id
}

output "vpc_cidr" {
  value = module.network.vpc_cidr
}

output "public_subnet_ids" {
  value = module.network.public_subnet_ids
}

output "private_subnet_ids" {
  value = module.network.private_subnet_ids
}

output "buckets" {
  value = module.data_lake.buckets
}

output "warehouse_uri" {
  value = module.data_lake.warehouse_uri
}

output "landing_bucket" {
  value = module.data_lake.buckets["landing"].name
}

output "stream_name" {
  value = module.ingestion.stream_name
}

output "stream_arn" {
  value = module.ingestion.stream_arn
}

output "shop_url" {
  value = "https://${module.source_app.cloudfront_domain}"
}

output "cloudfront_distribution_id" {
  value = module.source_app.cloudfront_distribution_id
}

output "web_bucket" {
  value = module.source_app.web_bucket
}

output "ecr_repository_url" {
  value = module.source_app.ecr_repository_url
}

output "ecs_cluster" {
  value = module.source_app.ecs_cluster_name
}

output "ecs_service" {
  value = module.source_app.ecs_service_name
}

output "api_task_role_name" {
  value = module.source_app.api_task_role_name
}

output "api_task_definition" {
  value = module.source_app.api_task_definition
}

output "api_security_group_id" {
  value = module.source_app.api_security_group_id
}

output "api_subnet_ids" {
  value = join(",", module.network.public_subnet_ids)
}

output "alb_arn_suffix" {
  value = module.source_app.alb_arn_suffix
}

output "target_group_arn_suffix" {
  value = module.source_app.target_group_arn_suffix
}

output "db_instance_id" {
  value = module.source_app.db_instance_id
}

output "db_secret_arn" {
  value = module.source_app.db_secret_arn
}

output "dms_replication_config_id" {
  value = module.cdc.replication_config_id
}

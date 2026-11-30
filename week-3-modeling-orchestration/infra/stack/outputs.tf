output "athena_workgroup" {
  value = module.query.workgroup
}

output "athena_workgroup_arn" {
  value = module.query.workgroup_arn
}

output "athena_results_uri" {
  value = "s3://${local.bucket["athena-results"].name}/dbt/"
}

output "redshift_endpoint" {
  value = module.warehouse.workgroup_endpoint
}

output "mwaa_url" {
  value = module.orchestration.webserver_url
}

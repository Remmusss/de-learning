output "glue_databases" {
  value = module.lakehouse.glue_databases
}

output "firehose_name" {
  value = module.stream_processing.firehose_name
}

output "realtime_table_name" {
  value = module.stream_processing.realtime_table_name
}

output "lambda_function_name" {
  value = module.stream_processing.lambda_function_name
}

output "lambda_dlq_name" {
  value = module.stream_processing.lambda_dlq_name
}

output "emr_application_id" {
  value = module.processing.emr_application_id
}

output "emr_job_role_arn" {
  value = module.processing.emr_job_role_arn
}

output "artifacts_uri" {
  value = module.processing.artifacts_uri
}

output "checkpoint_root" {
  value = module.processing.checkpoint_root
}

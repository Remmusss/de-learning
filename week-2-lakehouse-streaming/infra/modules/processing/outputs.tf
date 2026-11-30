output "emr_application_id" {
  value = aws_emrserverless_application.spark.id
}

output "emr_job_role_arn" {
  value = aws_iam_role.job.arn
}

output "artifacts_uri" {
  value = local.artifacts_uri
}

output "checkpoint_root" {
  value = "${local.artifacts_uri}/checkpoints"
}

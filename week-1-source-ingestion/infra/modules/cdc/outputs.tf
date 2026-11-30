output "replication_config_arn" {
  value = var.enabled ? aws_dms_replication_config.this[0].arn : null
}

output "replication_config_id" {
  value = var.enabled ? aws_dms_replication_config.this[0].replication_config_identifier : null
}

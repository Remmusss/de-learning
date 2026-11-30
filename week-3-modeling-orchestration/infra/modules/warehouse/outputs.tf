output "workgroup_endpoint" {
  value = var.enabled ? aws_redshiftserverless_workgroup.this[0].endpoint[0].address : null
}

output "workgroup_name" {
  value = var.enabled ? aws_redshiftserverless_workgroup.this[0].workgroup_name : null
}

output "spectrum_role_arn" {
  value = var.enabled ? aws_iam_role.spectrum[0].arn : null
}

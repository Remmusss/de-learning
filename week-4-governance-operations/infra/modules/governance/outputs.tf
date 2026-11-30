output "analyst_role_arn" {
  value = var.enabled ? aws_iam_role.analyst[0].arn : null
}

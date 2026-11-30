output "webserver_url" {
  value = var.enabled ? aws_mwaa_environment.this[0].webserver_url : null
}

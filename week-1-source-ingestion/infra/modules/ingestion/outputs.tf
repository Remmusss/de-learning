output "stream_name" {
  value = aws_kinesis_stream.clickstream.name
}

output "stream_arn" {
  value = aws_kinesis_stream.clickstream.arn
}

output "schema_registry_arn" {
  value = aws_glue_registry.this.arn
}

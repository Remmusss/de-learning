resource "aws_kinesis_stream" "clickstream" {
  name             = "${var.name}-clickstream"
  retention_period = 24
  encryption_type  = "KMS"
  kms_key_id       = var.kms_key_arn
  shard_count      = var.shard_count

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
}

resource "aws_glue_registry" "this" {
  registry_name = var.name
}

resource "aws_glue_schema" "clickstream" {
  schema_name       = "shop.clickstream.v1"
  registry_arn      = aws_glue_registry.this.arn
  data_format       = "AVRO"
  compatibility     = "BACKWARD"
  schema_definition = jsonencode(jsondecode(file(var.clickstream_schema_path)))
}

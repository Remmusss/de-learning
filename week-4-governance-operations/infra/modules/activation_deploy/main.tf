locals {
  dag_files     = fileset(var.dags_dir, "*.py")
  package_files = fileset(var.activation_src_dir, "activation/*.py")
}

resource "aws_s3_object" "dags" {
  for_each    = toset(local.dag_files)
  bucket      = var.artifacts_bucket_name
  key         = "airflow/dags/${each.value}"
  source      = "${var.dags_dir}/${each.value}"
  source_hash = filemd5("${var.dags_dir}/${each.value}")
  kms_key_id  = var.kms_key_arn
}

resource "aws_s3_object" "package" {
  for_each    = toset(local.package_files)
  bucket      = var.artifacts_bucket_name
  key         = "airflow/dags/${each.value}"
  source      = "${var.activation_src_dir}/${each.value}"
  source_hash = filemd5("${var.activation_src_dir}/${each.value}")
  kms_key_id  = var.kms_key_arn
}

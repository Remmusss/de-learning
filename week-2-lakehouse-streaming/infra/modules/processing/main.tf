data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
data "aws_partition" "current" {}

locals {
  account_id    = data.aws_caller_identity.current.account_id
  region        = data.aws_region.current.region
  partition     = data.aws_partition.current.partition
  artifacts_uri = "s3://${var.artifacts_bucket_name}/pipelines"
}

resource "aws_emrserverless_application" "spark" {
  name          = "${var.name}-spark"
  release_label = var.emr_release
  type          = "spark"
  architecture  = "ARM64"

  auto_start_configuration {
    enabled = true
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 10
  }

  maximum_capacity {
    cpu    = "16 vCPU"
    memory = "64 GB"
    disk   = "200 GB"
  }

  monitoring_configuration {
    s3_monitoring_configuration {
      log_uri            = "${local.artifacts_uri}/logs/"
      encryption_key_arn = var.kms_key_arn
    }
    managed_persistence_monitoring_configuration {
      enabled = true
    }
  }
}

data "aws_iam_policy_document" "emr_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "job" {
  name               = "${var.name}-emr-job"
  assume_role_policy = data.aws_iam_policy_document.emr_assume.json
}

data "aws_iam_policy_document" "job" {
  statement {
    sid       = "LakeReadWrite"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation", "s3:AbortMultipartUpload"]
    resources = [var.lake_bucket_arn, "${var.lake_bucket_arn}/*"]
  }
  statement {
    sid       = "LandingRead"
    actions   = ["s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = [var.landing_bucket_arn, "${var.landing_bucket_arn}/*"]
  }
  statement {
    sid       = "ArtifactsAndCheckpoints"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = [var.artifacts_bucket_arn, "${var.artifacts_bucket_arn}/pipelines/*"]
  }
  statement {
    sid = "GlueCatalog"
    actions = [
      "glue:GetDatabase", "glue:GetDatabases", "glue:CreateDatabase",
      "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable",
      "glue:GetPartitions", "glue:BatchGetPartition",
    ]
    resources = concat(
      ["arn:${local.partition}:glue:${local.region}:${local.account_id}:catalog"],
      [for db in var.glue_databases : db.arn],
      [for db in var.glue_databases : "arn:${local.partition}:glue:${local.region}:${local.account_id}:table/${db.name}/*"],
    )
  }
  statement {
    sid       = "Kms"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = [var.kms_key_arn]
  }
}

resource "aws_iam_role_policy" "job" {
  role   = aws_iam_role.job.id
  policy = data.aws_iam_policy_document.job.json
}

data "archive_file" "pipelines" {
  type        = "zip"
  source_dir  = var.pipelines_src_dir
  output_path = "${path.module}/.build/pipelines.zip"
  excludes    = ["**/__pycache__/**", "pipelines/streaming/**"]
}

resource "aws_s3_object" "pipelines_zip" {
  bucket      = var.artifacts_bucket_name
  key         = "pipelines/pipelines.zip"
  source      = data.archive_file.pipelines.output_path
  source_hash = data.archive_file.pipelines.output_base64sha256
  kms_key_id  = var.kms_key_arn
}

resource "aws_s3_object" "entrypoint" {
  bucket      = var.artifacts_bucket_name
  key         = "pipelines/run.py"
  source      = "${var.pipelines_src_dir}/pipelines/run.py"
  source_hash = filebase64sha256("${var.pipelines_src_dir}/pipelines/run.py")
  kms_key_id  = var.kms_key_arn
}

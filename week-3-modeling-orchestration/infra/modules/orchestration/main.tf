data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
data "aws_partition" "current" {}

locals {
  count      = var.enabled ? 1 : 0
  account_id = data.aws_caller_identity.current.account_id
  region     = data.aws_region.current.region
  partition  = data.aws_partition.current.partition
  env_name   = "${var.name}-airflow"
  dag_files  = var.enabled ? fileset(var.dags_dir, "**/*.py") : []
  pipe_files = var.enabled ? fileset(var.pipelines_src_dir, "pipelines/**/*.py") : []
  dbt_files = var.enabled ? setsubtract(
    fileset(var.dbt_project_dir, "**"),
    concat(tolist(fileset(var.dbt_project_dir, "target/**")), tolist(fileset(var.dbt_project_dir, "dbt_packages/**")), tolist(fileset(var.dbt_project_dir, "logs/**"))),
  ) : []
}

resource "aws_s3_object" "dags" {
  for_each    = toset(local.dag_files)
  bucket      = var.artifacts_bucket_name
  key         = "airflow/dags/${each.value}"
  source      = "${var.dags_dir}/${each.value}"
  source_hash = filemd5("${var.dags_dir}/${each.value}")
  kms_key_id  = var.kms_key_arn
}

resource "aws_s3_object" "pipelines" {
  for_each    = toset(local.pipe_files)
  bucket      = var.artifacts_bucket_name
  key         = "airflow/dags/${each.value}"
  source      = "${var.pipelines_src_dir}/${each.value}"
  source_hash = filemd5("${var.pipelines_src_dir}/${each.value}")
  kms_key_id  = var.kms_key_arn
}

resource "aws_s3_object" "dbt" {
  for_each    = toset(local.dbt_files)
  bucket      = var.artifacts_bucket_name
  key         = "airflow/dags/dbt/ecom/${each.value}"
  source      = "${var.dbt_project_dir}/${each.value}"
  source_hash = filemd5("${var.dbt_project_dir}/${each.value}")
  kms_key_id  = var.kms_key_arn
}

resource "aws_s3_object" "requirements" {
  count      = local.count
  bucket     = var.artifacts_bucket_name
  key        = "airflow/requirements.txt"
  kms_key_id = var.kms_key_arn
  content    = <<-EOT
    astronomer-cosmos>=1.10
    trino>=0.331
    psycopg[binary]>=3.2
  EOT
}

resource "aws_s3_object" "startup" {
  count      = local.count
  bucket     = var.artifacts_bucket_name
  key        = "airflow/startup.sh"
  kms_key_id = var.kms_key_arn
  content    = <<-EOT
    #!/bin/sh
    export ECOM_ENV=aws
    export ECOM_PROJECT=${var.name}
    export ECOM_AWS_REGION=${local.region}
    export ECOM_WAREHOUSE=${var.warehouse_uri}
    export ECOM_LANDING_URI=s3://${var.landing_bucket_name}
    export ECOM_ARTIFACTS_URI=${var.artifacts_uri}
    export ECOM_CHECKPOINT_ROOT=${var.checkpoint_root}
    export ECOM_EMR_APPLICATION_ID=${var.emr_application_id}
    export ECOM_EMR_JOB_ROLE_ARN=${var.emr_job_role_arn}
    export ECOM_ATHENA_WORKGROUP=${var.athena_workgroup}
    export ECOM_ATHENA_RESULTS=s3://${var.athena_results_bucket_name}/dbt/
    export ECOM_DBT_PROJECT_DIR=/usr/local/airflow/dags/dbt/ecom
    export ECOM_DBT_EXECUTABLE=/usr/local/airflow/dbt_venv/bin/dbt
    if [ ! -x /usr/local/airflow/dbt_venv/bin/dbt ]; then
      python3 -m venv /usr/local/airflow/dbt_venv
      /usr/local/airflow/dbt_venv/bin/pip install --quiet "dbt-core~=1.11.0" "dbt-athena~=1.11.0"
    fi
  EOT
}

resource "aws_security_group" "mwaa" {
  count       = local.count
  name        = "${var.name}-mwaa"
  description = "MWAA environment, self-referencing as required by the service"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "mwaa_self" {
  count                        = local.count
  security_group_id            = aws_security_group.mwaa[0].id
  referenced_security_group_id = aws_security_group.mwaa[0].id
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "mwaa_all" {
  count             = local.count
  security_group_id = aws_security_group.mwaa[0].id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
}

data "aws_iam_policy_document" "mwaa_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["airflow.amazonaws.com", "airflow-env.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "mwaa" {
  count              = local.count
  name               = "${var.name}-mwaa"
  assume_role_policy = data.aws_iam_policy_document.mwaa_assume.json
}

data "aws_iam_policy_document" "mwaa" {
  statement {
    sid       = "PublishMetrics"
    actions   = ["airflow:PublishMetrics"]
    resources = ["arn:${local.partition}:airflow:${local.region}:${local.account_id}:environment/${local.env_name}"]
  }
  statement {
    sid       = "ReadDagBucket"
    actions   = ["s3:GetObject*", "s3:GetBucket*", "s3:List*"]
    resources = [var.artifacts_bucket_arn, "${var.artifacts_bucket_arn}/*"]
  }
  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogStream", "logs:CreateLogGroup", "logs:PutLogEvents", "logs:GetLogEvents", "logs:GetLogRecord", "logs:GetLogGroupFields", "logs:GetQueryResults", "logs:DescribeLogGroups"]
    resources = ["arn:${local.partition}:logs:${local.region}:${local.account_id}:log-group:airflow-${local.env_name}-*"]
  }
  statement {
    sid       = "CloudWatchMetrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]
  }
  statement {
    sid       = "CeleryQueue"
    actions   = ["sqs:ChangeMessageVisibility", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:GetQueueUrl", "sqs:ReceiveMessage", "sqs:SendMessage"]
    resources = ["arn:${local.partition}:sqs:${local.region}:*:airflow-celery-*"]
  }
  statement {
    sid       = "Kms"
    actions   = ["kms:Decrypt", "kms:DescribeKey", "kms:GenerateDataKey*", "kms:Encrypt"]
    resources = [var.kms_key_arn]
  }
  statement {
    sid       = "RunEmrServerless"
    actions   = ["emr-serverless:StartJobRun", "emr-serverless:GetJobRun", "emr-serverless:CancelJobRun", "emr-serverless:GetApplication", "emr-serverless:StartApplication"]
    resources = ["arn:${local.partition}:emr-serverless:${local.region}:${local.account_id}:/applications/${var.emr_application_id}", "arn:${local.partition}:emr-serverless:${local.region}:${local.account_id}:/applications/${var.emr_application_id}/jobruns/*"]
  }
  statement {
    sid       = "PassEmrJobRole"
    actions   = ["iam:PassRole"]
    resources = [var.emr_job_role_arn]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["emr-serverless.amazonaws.com"]
    }
  }
  statement {
    sid       = "AthenaForDbt"
    actions   = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:StopQueryExecution", "athena:GetWorkGroup"]
    resources = [var.athena_workgroup_arn]
  }
  statement {
    sid       = "GlueForDbt"
    actions   = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable", "glue:GetPartitions", "glue:BatchCreatePartition", "glue:BatchDeletePartition"]
    resources = ["*"]
  }
  statement {
    sid       = "LakeForDbt"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation", "s3:AbortMultipartUpload"]
    resources = [var.lake_bucket_arn, "${var.lake_bucket_arn}/*", var.athena_results_bucket_arn, "${var.athena_results_bucket_arn}/*"]
  }
  statement {
    sid       = "ServingSecret"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [var.db_secret_arn]
  }
}

resource "aws_iam_role_policy" "mwaa" {
  count  = local.count
  role   = aws_iam_role.mwaa[0].id
  policy = data.aws_iam_policy_document.mwaa.json
}

resource "aws_mwaa_environment" "this" {
  count                            = local.count
  name                             = local.env_name
  airflow_version                  = var.airflow_version
  environment_class                = "mw1.micro"
  execution_role_arn               = aws_iam_role.mwaa[0].arn
  kms_key                          = var.kms_key_arn
  source_bucket_arn                = var.artifacts_bucket_arn
  dag_s3_path                      = "airflow/dags"
  requirements_s3_path             = aws_s3_object.requirements[0].key
  requirements_s3_object_version   = aws_s3_object.requirements[0].version_id
  startup_script_s3_path           = aws_s3_object.startup[0].key
  startup_script_s3_object_version = aws_s3_object.startup[0].version_id
  webserver_access_mode            = "PUBLIC_ONLY"
  max_workers                      = 1

  network_configuration {
    security_group_ids = [aws_security_group.mwaa[0].id]
    subnet_ids         = var.private_subnet_ids
  }

  logging_configuration {
    dag_processing_logs {
      enabled   = true
      log_level = "WARNING"
    }
    scheduler_logs {
      enabled   = true
      log_level = "WARNING"
    }
    task_logs {
      enabled   = true
      log_level = "INFO"
    }
    webserver_logs {
      enabled   = true
      log_level = "WARNING"
    }
    worker_logs {
      enabled   = true
      log_level = "WARNING"
    }
  }

  depends_on = [aws_iam_role_policy.mwaa, aws_s3_object.dags]
}

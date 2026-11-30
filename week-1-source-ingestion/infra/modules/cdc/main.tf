data "aws_partition" "current" {}

locals {
  partition = data.aws_partition.current.partition
  count     = var.enabled ? 1 : 0
}

data "aws_iam_policy_document" "dms_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["dms.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "dms_vpc" {
  count              = var.enabled && var.create_dms_service_roles ? 1 : 0
  name               = "dms-vpc-role"
  assume_role_policy = data.aws_iam_policy_document.dms_assume.json
}

resource "aws_iam_role_policy_attachment" "dms_vpc" {
  count      = var.enabled && var.create_dms_service_roles ? 1 : 0
  role       = aws_iam_role.dms_vpc[0].name
  policy_arn = "arn:${local.partition}:iam::aws:policy/service-role/AmazonDMSVPCManagementRole"
}

resource "aws_iam_role" "dms_logs" {
  count              = var.enabled && var.create_dms_service_roles ? 1 : 0
  name               = "dms-cloudwatch-logs-role"
  assume_role_policy = data.aws_iam_policy_document.dms_assume.json
}

resource "aws_iam_role_policy_attachment" "dms_logs" {
  count      = var.enabled && var.create_dms_service_roles ? 1 : 0
  role       = aws_iam_role.dms_logs[0].name
  policy_arn = "arn:${local.partition}:iam::aws:policy/service-role/AmazonDMSCloudWatchLogsRole"
}

resource "aws_security_group" "dms" {
  count       = local.count
  name        = "${var.name}-dms"
  description = "DMS Serverless replication"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_egress_rule" "dms_to_db" {
  count                        = local.count
  security_group_id            = aws_security_group.dms[0].id
  referenced_security_group_id = var.db_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

resource "aws_vpc_security_group_egress_rule" "dms_https" {
  count             = local.count
  security_group_id = aws_security_group.dms[0].id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_security_group_ingress_rule" "db_from_dms" {
  count                        = local.count
  security_group_id            = var.db_security_group_id
  referenced_security_group_id = aws_security_group.dms[0].id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

resource "aws_dms_replication_subnet_group" "this" {
  count                                = local.count
  replication_subnet_group_id          = var.name
  replication_subnet_group_description = "${var.name} DMS"
  subnet_ids                           = var.private_subnet_ids
  depends_on                           = [aws_iam_role_policy_attachment.dms_vpc]
}

resource "aws_iam_role" "dms_access" {
  count              = local.count
  name               = "${var.name}-dms-access"
  assume_role_policy = data.aws_iam_policy_document.dms_assume.json
}

data "aws_iam_policy_document" "dms_access" {
  statement {
    sid       = "ReadSourceSecret"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [var.db_secret_arn]
  }
  statement {
    sid       = "WriteLanding"
    actions   = ["s3:PutObject", "s3:DeleteObject", "s3:PutObjectTagging", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = [var.landing_bucket_arn, "${var.landing_bucket_arn}/dms/*"]
  }
  statement {
    sid       = "Kms"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = [var.kms_key_arn]
  }
}

resource "aws_iam_role_policy" "dms_access" {
  count  = local.count
  role   = aws_iam_role.dms_access[0].id
  policy = data.aws_iam_policy_document.dms_access.json
}

resource "aws_dms_endpoint" "source" {
  count                           = local.count
  endpoint_id                     = "${var.name}-postgres"
  endpoint_type                   = "source"
  engine_name                     = "postgres"
  database_name                   = var.db_name
  ssl_mode                        = "require"
  secrets_manager_arn             = var.db_secret_arn
  secrets_manager_access_role_arn = aws_iam_role.dms_access[0].arn
  kms_key_arn                     = var.kms_key_arn

  postgres_settings {
    plugin_name                  = "test-decoding"
    heartbeat_enable             = true
    heartbeat_frequency          = 5
    capture_ddls                 = false
    fail_tasks_on_lob_truncation = true
  }

  depends_on = [aws_iam_role_policy.dms_access]
}

resource "aws_dms_s3_endpoint" "target" {
  count                             = local.count
  endpoint_id                       = "${var.name}-landing"
  endpoint_type                     = "target"
  bucket_name                       = var.landing_bucket_name
  bucket_folder                     = "dms"
  service_access_role_arn           = aws_iam_role.dms_access[0].arn
  data_format                       = "parquet"
  parquet_version                   = "parquet-2-0"
  parquet_timestamp_in_millisecond  = true
  include_op_for_full_load          = true
  timestamp_column_name             = "_dms_ts"
  cdc_max_batch_interval            = 60
  cdc_min_file_size                 = 32000
  encryption_mode                   = "SSE_KMS"
  server_side_encryption_kms_key_id = var.kms_key_arn

  depends_on = [aws_iam_role_policy.dms_access]
}

resource "aws_dms_replication_config" "this" {
  count                         = local.count
  replication_config_identifier = var.name
  resource_identifier           = var.name
  replication_type              = "full-load-and-cdc"
  source_endpoint_arn           = aws_dms_endpoint.source[0].endpoint_arn
  target_endpoint_arn           = aws_dms_s3_endpoint.target[0].endpoint_arn
  start_replication             = var.start_replication

  table_mappings = jsonencode({
    rules = [
      {
        rule-type      = "selection"
        rule-id        = "1"
        rule-name      = "include-public"
        object-locator = { schema-name = "public", table-name = "%" }
        rule-action    = "include"
      },
      {
        rule-type      = "selection"
        rule-id        = "2"
        rule-name      = "exclude-outbox"
        object-locator = { schema-name = "public", table-name = "outbox" }
        rule-action    = "exclude"
      },
      {
        rule-type      = "selection"
        rule-id        = "3"
        rule-name      = "exclude-alembic"
        object-locator = { schema-name = "public", table-name = "alembic_version" }
        rule-action    = "exclude"
      },
    ]
  })

  replication_settings = jsonencode({
    Logging = {
      EnableLogging = true
    }
    FullLoadSettings = {
      TargetTablePrepMode = "DO_NOTHING"
    }
  })

  compute_config {
    replication_subnet_group_id  = aws_dms_replication_subnet_group.this[0].replication_subnet_group_id
    vpc_security_group_ids       = [aws_security_group.dms[0].id]
    min_capacity_units           = 1
    max_capacity_units           = var.max_capacity_units
    multi_az                     = false
    preferred_maintenance_window = "sun:18:00-sun:19:00"
  }
}

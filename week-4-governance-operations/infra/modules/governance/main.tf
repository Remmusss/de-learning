data "aws_caller_identity" "current" {}
data "aws_iam_session_context" "current" {
  arn = data.aws_caller_identity.current.arn
}
data "aws_partition" "current" {}

locals {
  count       = var.enabled ? 1 : 0
  partition   = data.aws_partition.current.partition
  sensitivity = { bronze = "restricted", silver = "restricted", snapshots = "restricted", staging = "internal", intermediate = "internal", marts = "public", reference = "public" }
}

resource "aws_lakeformation_data_lake_settings" "this" {
  count  = local.count
  admins = distinct(concat([data.aws_iam_session_context.current.issuer_arn], var.extra_admin_arns))

  create_database_default_permissions {
    principal   = "IAM_ALLOWED_PRINCIPALS"
    permissions = ["ALL"]
  }
  create_table_default_permissions {
    principal   = "IAM_ALLOWED_PRINCIPALS"
    permissions = ["ALL"]
  }
}

resource "aws_lakeformation_resource" "lake" {
  count                   = local.count
  arn                     = var.lake_bucket_arn
  use_service_linked_role = true
  hybrid_access_enabled   = true
  depends_on              = [aws_lakeformation_data_lake_settings.this]
}

resource "aws_lakeformation_lf_tag" "sensitivity" {
  count      = local.count
  key        = "sensitivity"
  values     = distinct(values(local.sensitivity))
  depends_on = [aws_lakeformation_data_lake_settings.this]
}

resource "aws_lakeformation_resource_lf_tags" "database" {
  for_each = var.enabled ? var.glue_databases : {}

  database {
    name = each.value.name
  }

  lf_tag {
    key   = aws_lakeformation_lf_tag.sensitivity[0].key
    value = local.sensitivity[each.key]
  }
}

data "aws_iam_policy_document" "analyst_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = ["arn:${local.partition}:iam::${data.aws_caller_identity.current.account_id}:root"]
    }
    condition {
      test     = "Bool"
      variable = "aws:MultiFactorAuthPresent"
      values   = ["true"]
    }
  }
}

resource "aws_iam_role" "analyst" {
  count              = local.count
  name               = "${var.name}-analyst"
  assume_role_policy = data.aws_iam_policy_document.analyst_assume.json
}

data "aws_iam_policy_document" "analyst" {
  statement {
    sid       = "Athena"
    actions   = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:StopQueryExecution", "athena:GetWorkGroup", "athena:ListQueryExecutions"]
    resources = [var.athena_workgroup_arn]
  }
  statement {
    sid       = "LakeFormationData"
    actions   = ["lakeformation:GetDataAccess", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartitions"]
    resources = ["*"]
  }
  statement {
    sid       = "AthenaResults"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = [var.athena_results_bucket_arn, "${var.athena_results_bucket_arn}/*"]
  }
  statement {
    sid       = "Kms"
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [var.kms_key_arn]
  }
}

resource "aws_iam_role_policy" "analyst" {
  count  = local.count
  role   = aws_iam_role.analyst[0].id
  policy = data.aws_iam_policy_document.analyst.json
}

resource "aws_lakeformation_permissions" "analyst_public_tables" {
  count       = local.count
  principal   = aws_iam_role.analyst[0].arn
  permissions = ["SELECT", "DESCRIBE"]

  lf_tag_policy {
    resource_type = "TABLE"
    expression {
      key    = aws_lakeformation_lf_tag.sensitivity[0].key
      values = ["public"]
    }
  }
}

resource "aws_lakeformation_permissions" "analyst_public_databases" {
  count       = local.count
  principal   = aws_iam_role.analyst[0].arn
  permissions = ["DESCRIBE"]

  lf_tag_policy {
    resource_type = "DATABASE"
    expression {
      key    = aws_lakeformation_lf_tag.sensitivity[0].key
      values = ["public"]
    }
  }
}

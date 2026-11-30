data "aws_region" "current" {}

locals {
  region = data.aws_region.current.region
}

locals {
  alarms = {
    alb-5xx = {
      namespace   = "AWS/ApplicationELB"
      metric      = "HTTPCode_Target_5XX_Count"
      statistic   = "Sum"
      threshold   = 10
      period      = 300
      dimensions  = { LoadBalancer = var.alb_arn_suffix, TargetGroup = var.target_group_arn_suffix }
      description = "shop-api returns 5xx"
    }
    api-unhealthy = {
      namespace   = "AWS/ApplicationELB"
      metric      = "UnHealthyHostCount"
      statistic   = "Maximum"
      threshold   = 0
      period      = 60
      dimensions  = { LoadBalancer = var.alb_arn_suffix, TargetGroup = var.target_group_arn_suffix }
      description = "shop-api tasks failing health checks"
    }
    kinesis-iterator-age = {
      namespace   = "AWS/Lambda"
      metric      = "IteratorAge"
      statistic   = "Maximum"
      threshold   = 300000
      period      = 300
      dimensions  = { FunctionName = var.lambda_function_name }
      description = "real-time KPI consumer is lagging more than 5 minutes"
    }
    lambda-errors = {
      namespace   = "AWS/Lambda"
      metric      = "Errors"
      statistic   = "Sum"
      threshold   = 0
      period      = 300
      dimensions  = { FunctionName = var.lambda_function_name }
      description = "real-time KPI Lambda errors"
    }
    lambda-dlq = {
      namespace   = "AWS/SQS"
      metric      = "ApproximateNumberOfMessagesVisible"
      statistic   = "Maximum"
      threshold   = 0
      period      = 300
      dimensions  = { QueueName = var.lambda_dlq_name }
      description = "records landed in the KPI dead-letter queue"
    }
    firehose-iceberg-failures = {
      namespace   = "AWS/Firehose"
      metric      = "DeliveryToIceberg.Success"
      statistic   = "Minimum"
      threshold   = 1
      period      = 900
      dimensions  = { DeliveryStreamName = var.firehose_name }
      description = "Firehose failed to commit clickstream to the Iceberg bronze table"
      comparison  = "LessThanThreshold"
    }
    rds-cpu = {
      namespace   = "AWS/RDS"
      metric      = "CPUUtilization"
      statistic   = "Average"
      threshold   = 80
      period      = 300
      dimensions  = { DBInstanceIdentifier = var.db_instance_id }
      description = "OLTP database CPU above 80%"
    }
    rds-storage = {
      namespace   = "AWS/RDS"
      metric      = "FreeStorageSpace"
      statistic   = "Minimum"
      threshold   = 2147483648
      period      = 300
      dimensions  = { DBInstanceIdentifier = var.db_instance_id }
      description = "OLTP database has less than 2 GiB free"
      comparison  = "LessThanThreshold"
    }
    rds-replication-slot-lag = {
      namespace   = "AWS/RDS"
      metric      = "OldestReplicationSlotLag"
      statistic   = "Maximum"
      threshold   = 1073741824
      period      = 300
      dimensions  = { DBInstanceIdentifier = var.db_instance_id }
      description = "CDC replication slot is retaining more than 1 GiB of WAL"
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "this" {
  for_each            = local.alarms
  alarm_name          = "${var.name}-${each.key}"
  alarm_description   = each.value.description
  namespace           = each.value.namespace
  metric_name         = each.value.metric
  statistic           = each.value.statistic
  period              = each.value.period
  evaluation_periods  = 1
  threshold           = each.value.threshold
  comparison_operator = lookup(each.value, "comparison", "GreaterThanThreshold")
  dimensions          = each.value.dimensions
  treat_missing_data  = "notBreaching"
  alarm_actions       = [var.alerts_topic_arn]
  ok_actions          = [var.alerts_topic_arn]
}

resource "aws_cloudwatch_dashboard" "this" {
  dashboard_name = var.name
  dashboard_body = jsonencode({
    widgets = [
      {
        type = "metric", x = 0, y = 0, width = 12, height = 6
        properties = {
          title  = "API traffic and errors"
          region = local.region
          stat   = "Sum"
          period = 60
          metrics = [
            ["AWS/ApplicationELB", "RequestCount", "LoadBalancer", var.alb_arn_suffix],
            [".", "HTTPCode_Target_5XX_Count", ".", "."],
            [".", "TargetResponseTime", ".", ".", { stat = "p95" }],
          ]
        }
      },
      {
        type = "metric", x = 12, y = 0, width = 12, height = 6
        properties = {
          title  = "Clickstream pipeline"
          region = local.region
          stat   = "Sum"
          period = 60
          metrics = [
            ["AWS/Kinesis", "IncomingRecords", "StreamName", var.stream_name],
            ["AWS/Firehose", "DeliveryToIceberg.Records", "DeliveryStreamName", var.firehose_name],
            ["AWS/Lambda", "IteratorAge", "FunctionName", var.lambda_function_name, { stat = "Maximum" }],
          ]
        }
      },
      {
        type = "metric", x = 0, y = 6, width = 12, height = 6
        properties = {
          title  = "OLTP database"
          region = local.region
          period = 300
          metrics = [
            ["AWS/RDS", "CPUUtilization", "DBInstanceIdentifier", var.db_instance_id],
            [".", "DatabaseConnections", ".", "."],
            [".", "OldestReplicationSlotLag", ".", "."],
          ]
        }
      },
      {
        type = "metric", x = 12, y = 6, width = 12, height = 6
        properties = {
          title  = "ECS shop-api"
          region = local.region
          period = 300
          metrics = [
            ["AWS/ECS", "CPUUtilization", "ClusterName", var.ecs_cluster_name, "ServiceName", var.ecs_service_name],
            [".", "MemoryUtilization", ".", ".", ".", "."],
          ]
        }
      },
    ]
  })
}

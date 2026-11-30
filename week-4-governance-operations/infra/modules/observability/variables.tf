variable "name" {
  type = string
}

variable "alerts_topic_arn" {
  type = string
}

variable "alb_arn_suffix" {
  type = string
}

variable "target_group_arn_suffix" {
  type = string
}

variable "lambda_function_name" {
  type = string
}

variable "lambda_dlq_name" {
  type = string
}

variable "stream_name" {
  type = string
}

variable "firehose_name" {
  type = string
}

variable "db_instance_id" {
  type = string
}

variable "ecs_cluster_name" {
  type = string
}

variable "ecs_service_name" {
  type = string
}

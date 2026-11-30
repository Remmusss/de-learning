output "firehose_name" {
  value = aws_kinesis_firehose_delivery_stream.clickstream.name
}

output "realtime_table_name" {
  value = aws_dynamodb_table.realtime.name
}

output "realtime_table_arn" {
  value = aws_dynamodb_table.realtime.arn
}

output "lambda_function_name" {
  value = aws_lambda_function.realtime_kpi.function_name
}

output "lambda_dlq_name" {
  value = aws_sqs_queue.lambda_dlq.name
}

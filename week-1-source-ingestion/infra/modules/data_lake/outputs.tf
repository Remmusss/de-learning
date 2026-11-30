output "buckets" {
  value = { for k, b in aws_s3_bucket.this : k => { name = b.bucket, arn = b.arn } }
}

output "logs_bucket_name" {
  value = aws_s3_bucket_policy.this["logs"].bucket
}

output "warehouse_uri" {
  value = "s3://${aws_s3_bucket.this["lakehouse"].bucket}/warehouse"
}

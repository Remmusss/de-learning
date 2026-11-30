variable "name" {
  type = string
}

variable "kms_key_arn" {
  type = string
}

variable "shard_count" {
  type    = number
  default = 1
}

variable "clickstream_schema_path" {
  type = string
}

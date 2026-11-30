variable "name" {
  type = string
}

variable "kms_key_arn" {
  type = string
}

variable "force_destroy" {
  type        = bool
  default     = false
  description = "Allow terraform destroy to delete non-empty buckets. Keep false outside of learning environments."
}

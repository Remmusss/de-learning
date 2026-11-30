data "terraform_remote_state" "week1" {
  backend = "s3"
  config = {
    bucket = var.state_bucket
    key    = "week-1/terraform.tfstate"
    region = var.region
  }
}

locals {
  name   = data.terraform_remote_state.week1.outputs.name
  week1  = data.terraform_remote_state.week1.outputs
  kms    = local.week1.kms_key_arn
  bucket = local.week1.buckets
}

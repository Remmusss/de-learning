data "terraform_remote_state" "week1" {
  backend = "s3"
  config = {
    bucket = var.state_bucket
    key    = "week-1/terraform.tfstate"
    region = var.region
  }
}

data "terraform_remote_state" "week2" {
  backend = "s3"
  config = {
    bucket = var.state_bucket
    key    = "week-2/terraform.tfstate"
    region = var.region
  }
}

data "terraform_remote_state" "week3" {
  backend = "s3"
  config = {
    bucket = var.state_bucket
    key    = "week-3/terraform.tfstate"
    region = var.region
  }
}

locals {
  week1  = data.terraform_remote_state.week1.outputs
  week2  = data.terraform_remote_state.week2.outputs
  week3  = data.terraform_remote_state.week3.outputs
  name   = local.week1.name
  kms    = local.week1.kms_key_arn
  bucket = local.week1.buckets
}

terraform {
  backend "s3" {
    key          = "week-3/terraform.tfstate"
    region       = "ap-southeast-1"
    encrypt      = true
    use_lockfile = true
  }
}

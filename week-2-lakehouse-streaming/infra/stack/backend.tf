terraform {
  backend "s3" {
    key          = "week-2/terraform.tfstate"
    region       = "ap-southeast-1"
    encrypt      = true
    use_lockfile = true
  }
}

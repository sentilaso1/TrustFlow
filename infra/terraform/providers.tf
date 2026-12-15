provider "aws" {
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = {
      Project   = "trustflow"
      ManagedBy = "terraform"
    }
  }
}

data "aws_caller_identity" "current" {}

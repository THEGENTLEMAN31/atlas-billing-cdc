variable "project" {
  description = "Project slug used in resource names."
  type        = string
  default     = "atlas-billing-cdc"
}

variable "aws_region" {
  description = "AWS region for the AWS target architecture."
  type        = string
  default     = "eu-west-3"
}

locals {
  tags = {
    Project     = var.project
    Environment = "demo"
    ManagedBy   = "terraform"
    Layer       = "foundation"
  }
}

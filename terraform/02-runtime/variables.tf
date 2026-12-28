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

variable "admin_cidr" {
  description = "CIDR allowed to reach the public RDS endpoint for seeding/validation (e.g. 203.0.113.10/32)."
  type        = string
  default     = "127.0.0.1/32"
}

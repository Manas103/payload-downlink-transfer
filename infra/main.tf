# Declares the S3 bucket and IAM policy this service would use in a real
# AWS deployment (the receiver's --s3-endpoint/--s3-bucket flags target
# exactly this bucket). `terraform validate` was run against no real
# credentials this session (see docs/terraform_validate_output.txt);
# `terraform apply` was not run, disclosed honestly rather than claimed.
terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

variable "region" {
  type    = string
  default = "us-west-2"
}

variable "bucket_name" {
  type    = string
  default = "payload-downlink-transfer-contacts"
}

provider "aws" {
  region = var.region
}

resource "aws_s3_bucket" "contacts" {
  bucket = var.bucket_name
}

resource "aws_iam_policy" "receiver_write" {
  name        = "payload-downlink-receiver-write"
  description = "Allows the ground-network ingest receiver to PUT completed contact objects."
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:PutObject", "s3:GetObject"]
      Resource = "${aws_s3_bucket.contacts.arn}/*"
    }]
  })
}

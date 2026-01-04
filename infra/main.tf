provider "aws" {
  region = "us-east-1"
}

# ECR Repository for API
resource "aws_ecr_repository" "api_repo" {
  name = "supply-chain-api"
}

# ECR Repository for Producer
resource "aws_ecr_repository" "producer_repo" {
  name = "supply-chain-producer"
}

# ECS Cluster
resource "aws_ecs_cluster" "main" {
  name = "supply-chain-cluster"
}

# Kafka (MSK) - simplified for example
# resource "aws_msk_cluster" "example" { ... }

# S3 for Data Lake
resource "aws_s3_bucket" "datalake" {
  bucket = "supply-chain-datalake-${var.environment}"
}

variable "environment" {
  default = "dev"
}


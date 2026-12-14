terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

locals {
  medallion_layers = toset(["bronze", "silver", "gold"])
  common_tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "Terraform"
    Domain      = "CoreBankingLending"
  }
}

# 1. Medallion S3 Buckets (Bronze, Silver, Gold)
resource "aws_s3_bucket" "lakehouse" {
  for_each      = local.medallion_layers
  bucket_prefix = "${var.project_name}-${each.key}-${var.environment}-"
  force_destroy = true
  tags          = merge(local.common_tags, { Layer = each.key })
}

resource "aws_s3_bucket_versioning" "lakehouse_versioning" {
  for_each = aws_s3_bucket.lakehouse
  bucket   = each.value.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse_sse" {
  for_each = aws_s3_bucket.lakehouse
  bucket   = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "lakehouse_block_public" {
  for_each                = aws_s3_bucket.lakehouse
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# 2. AWS Glue Data Catalog Databases per Medallion Layer
resource "aws_glue_catalog_database" "medallion_db" {
  for_each    = local.medallion_layers
  name        = "core_banking_${each.key}_${var.environment}"
  description = "Glue metadata catalog for ${each.key} Medallion layer"
}

# 3. Core Banking OLTP Database (RDS PostgreSQL 16)
resource "aws_db_instance" "core_banking_postgres" {
  identifier             = "${var.project_name}-oltp-${var.environment}"
  engine                 = "postgres"
  engine_version         = "16.3"
  instance_class         = "db.t4g.micro"
  allocated_storage      = 20
  storage_encrypted      = true
  db_name                = "core_banking"
  username               = var.db_username
  password               = var.db_password
  skip_final_snapshot    = true
  publicly_accessible    = false
  backup_retention_period = 7
  tags                   = local.common_tags
}

# 4. Low-Latency Borrower Risk Cache (ElastiCache Redis 7)
resource "aws_elasticache_cluster" "borrower_cache" {
  cluster_id           = "banking-cache-${var.environment}"
  engine               = "redis"
  engine_version       = "7.1"
  node_type            = "cache.t4g.micro"
  num_cache_nodes      = 1
  port                 = 6379
  tags                 = local.common_tags
}

output "s3_medallion_buckets" {
  value = { for k, b in aws_s3_bucket.lakehouse : k => b.bucket }
}

output "glue_databases" {
  value = { for k, db in aws_glue_catalog_database.medallion_db : k => db.name }
}
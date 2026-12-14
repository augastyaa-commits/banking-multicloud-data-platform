variable "aws_region" {
  description = "AWS region for the banking data platform"
  type        = string
  default     = "ap-south-1"
}

variable "project_name" {
  description = "Project prefix for resource naming"
  type        = string
  default     = "banking-multicloud-lakehouse"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "db_username" {
  description = "Master username for RDS PostgreSQL OLTP"
  type        = string
  default     = "banking_admin"
}

variable "db_password" {
  description = "Master password for RDS PostgreSQL OLTP"
  type        = string
  sensitive   = true
  default     = "ChangeMeInProd123!"
}

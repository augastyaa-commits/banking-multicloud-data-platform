terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }
}

provider "google" {
  project = var.gcp_project_id
  region  = var.gcp_region
}

locals {
  medallion_layers = toset(["bronze", "silver", "gold"])
}

# 1. Google Cloud Storage (GCS) Medallion Buckets
resource "google_storage_bucket" "lakehouse" {
  for_each                    = local.medallion_layers
  name                        = "${var.gcp_project_id}-${each.key}-${var.environment}"
  location                    = var.gcp_region
  uniform_bucket_level_access = true
  force_destroy               = true

  versioning {
    enabled = true
  }

  labels = {
    layer       = each.key
    environment = var.environment
    managed_by  = "terraform"
  }
}

# 2. BigQuery Analytical Datasets (Silver & Gold Warehouse Layer)
resource "google_bigquery_dataset" "medallion_bq" {
  for_each      = toset(["silver", "gold"])
  dataset_id    = "core_banking_${each.key}_${var.environment}"
  friendly_name = "Core Banking ${title(each.key)} Layer"
  location      = var.gcp_region

  labels = {
    layer       = each.key
    environment = var.environment
  }
}

# 3. Cloud SQL PostgreSQL 16 Instance
resource "google_sql_database_instance" "core_banking_pg" {
  name             = "banking-oltp-${var.environment}"
  database_version = "POSTGRES_16"
  region           = var.gcp_region
  deletion_protection = false

  settings {
    tier = "db-f1-micro"
    backup_configuration {
      enabled = true
    }
  }
}

output "gcs_medallion_buckets" {
  value = { for k, b in google_storage_bucket.lakehouse : k => b.name }
}

output "bigquery_datasets" {
  value = { for k, ds in google_bigquery_dataset.medallion_bq : k => ds.dataset_id }
}
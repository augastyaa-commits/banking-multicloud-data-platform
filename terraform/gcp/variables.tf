variable "gcp_project_id" {
  description = "GCP Project ID for multi-cloud lakehouse deployment"
  type        = string
  default     = "banking-lakehouse-multicloud"
}

variable "gcp_region" {
  description = "GCP region"
  type        = string
  default     = "asia-south1"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"
}

variable "project_id" {
  description = "GCP project ID (from TF_VAR_project_id in .env)"
  type        = string
}

variable "region" {
  description = "BigQuery / GCS location, e.g. US (from TF_VAR_region in .env)"
  type        = string
}
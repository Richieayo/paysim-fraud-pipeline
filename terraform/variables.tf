variable "project_id" {
  description = "GCP project ID (from TF_VAR_project_id in .env)"
  type        = string
}

variable "region" {
  description = "BigQuery / GCS location, e.g. US (from TF_VAR_region in .env)"
  type        = string
}

variable "kafka_advertised_host" {
  description = "Host the broker advertises to clients on your laptop (from .env)"
  type        = string
}

variable "kafka_external_port" {
  description = "Host port mapped to the broker's EXTERNAL listener (from .env)"
  type        = number
}
# Runtime identity for Project 3 (Spark sink, dbt, Airflow).
# Deliberately has NO roles yet: Day 2 grants dataset-level access only.
resource "google_service_account" "pipeline" {
  account_id   = "paysim-pipeline"
  display_name = "PaySim pipeline"
  description  = "Runtime identity for the PaySim fraud pipeline (Project 3)"
}

output "pipeline_sa_email" {
  value = google_service_account.pipeline.email
}


resource "google_bigquery_dataset_iam_member" "pipeline_editor" {
  for_each = google_bigquery_dataset.layer

  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

# Run query jobs. Project-level by necessity; _member is additive, so
# Project 1's existing role holders are untouched.
resource "google_project_iam_member" "pipeline_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}
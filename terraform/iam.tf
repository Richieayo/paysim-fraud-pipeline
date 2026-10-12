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

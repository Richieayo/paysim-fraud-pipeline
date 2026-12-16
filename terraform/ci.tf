# CI: GitHub Actions builds every pull request as its own identity, into its own dataset.
# It can read the raw sources and write paysim_ci only: never the live or shadow datasets.

resource "google_bigquery_dataset" "ci" {
  dataset_id  = "paysim_ci"
  location    = var.region
  description = "Throwaway CI builds from GitHub Actions; tables expire after 24 hours"

  default_table_expiration_ms = 86400000 # 24h: CI output cleans itself up
  delete_contents_on_destroy  = true
}

resource "google_service_account" "ci" {
  account_id   = "paysim-ci"
  display_name = "PaySim CI"
  description  = "GitHub Actions identity: reads paysim_raw, writes paysim_ci only"
}

resource "google_bigquery_dataset_iam_member" "ci_editor" {
  dataset_id = google_bigquery_dataset.ci.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.ci.email}"
}

# Read-only on the sources; CI builds staging onwards itself
resource "google_bigquery_dataset_iam_member" "ci_raw_reader" {
  dataset_id = google_bigquery_dataset.layer["raw"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.ci.email}"
}

resource "google_project_iam_member" "ci_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.ci.email}"
}

output "ci_sa_email" {
  value = google_service_account.ci.email
}

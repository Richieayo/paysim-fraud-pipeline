provider "google" {
  project = var.project_id

  # Tags every resource so Project 3 costs can be filtered on the shared bill
  default_labels = {
    project = "paysim"
  }
}
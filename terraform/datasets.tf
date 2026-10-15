locals {
    datasets = {
        raw = "Landing zone: Spark-written PaySim events and velocity aggregates"
        staging = "dbt staging: typed and renamed, one model per source table"
        intermediate = "dbt intermediate: account features and fraud flag rollup"
        marts        = "dbt marts: facts, dimensions and fraud alerts"
        audit        = "Blue-green shadow builds and validation comparisons"
    }
}

resource "google_bigquery_dataset" "layer" {
  for_each = local.datasets

  dataset_id  = "paysim_${each.key}"
  location    = var.region
  description = each.value

  delete_contents_on_destroy = true
}

output "dataset_ids" {
  value = [for d in google_bigquery_dataset.layer : d.dataset_id]
}
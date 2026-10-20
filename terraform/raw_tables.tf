# Raw landing tables. Schema lives here so it's reviewed in code, not inferred by Spark.
# All columns NULLABLE on purpose: completeness is enforced by dbt tests, where failures are visible.

resource "google_bigquery_table" "raw_transactions" {
  dataset_id          = google_bigquery_dataset.layer["raw"].dataset_id
  table_id            = "transactions"
  description         = "Every PaySim event read from Kafka, including late arrivals"
  deletion_protection = false # allows the destroy/rebuild cycle

  time_partitioning {
    type  = "DAY"
    field = "event_time"
  }
  clustering = ["nameDest"]

  schema = jsonencode([
    { name = "step", type = "INT64", mode = "NULLABLE" },
    { name = "type", type = "STRING", mode = "NULLABLE" },
    { name = "amount", type = "NUMERIC", mode = "NULLABLE" },
    { name = "nameOrig", type = "STRING", mode = "NULLABLE" },
    { name = "oldbalanceOrg", type = "NUMERIC", mode = "NULLABLE" },
    { name = "newbalanceOrig", type = "NUMERIC", mode = "NULLABLE" },
    { name = "nameDest", type = "STRING", mode = "NULLABLE" },
    { name = "oldbalanceDest", type = "NUMERIC", mode = "NULLABLE" },
    { name = "newbalanceDest", type = "NUMERIC", mode = "NULLABLE" },
    { name = "isFraud", type = "INT64", mode = "NULLABLE" },
    { name = "isFlaggedFraud", type = "INT64", mode = "NULLABLE" },
    { name = "event_time", type = "TIMESTAMP", mode = "NULLABLE", description = "Simulated time: base + (step - 1) hours" },
    { name = "produced_at", type = "TIMESTAMP", mode = "NULLABLE", description = "When the producer sent it" },
    { name = "kafka_partition", type = "INT64", mode = "NULLABLE" },
    { name = "kafka_offset", type = "INT64", mode = "NULLABLE", description = "With kafka_partition, uniquely identifies a message" },
    { name = "ingested_at", type = "TIMESTAMP", mode = "NULLABLE", description = "When Spark wrote it to BigQuery" },
  ])
}

resource "google_bigquery_table" "raw_dest_velocity_hourly" {
  dataset_id          = google_bigquery_dataset.layer["raw"].dataset_id
  table_id            = "dest_velocity_hourly"
  description         = "Hourly inflow per receiving account, emitted once the watermark closes the window"
  deletion_protection = false

  time_partitioning {
    type  = "DAY"
    field = "window_start"
  }
  clustering = ["nameDest"]

  schema = jsonencode([
    { name = "window_start", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "window_end", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "nameDest", type = "STRING", mode = "NULLABLE" },
    { name = "tx_count", type = "INT64", mode = "NULLABLE" },
    { name = "total_amount", type = "NUMERIC", mode = "NULLABLE" },
    { name = "max_amount", type = "NUMERIC", mode = "NULLABLE" },
    { name = "transfer_count", type = "INT64", mode = "NULLABLE" },
    { name = "cash_out_count", type = "INT64", mode = "NULLABLE" },
    { name = "fraud_count", type = "INT64", mode = "NULLABLE" },
    { name = "ingested_at", type = "TIMESTAMP", mode = "NULLABLE" },
  ])
}
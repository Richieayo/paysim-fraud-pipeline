#!/usr/bin/env bash
# Runs the Spark streaming job in Docker on the paysim network. Load .env first.
set -euo pipefail
: "${SPARK_IMAGE:?SPARK_IMAGE not set - run: set -a; source .env; set +a}"
: "${PAYSIM_SA_KEY_PATH:?PAYSIM_SA_KEY_PATH not set}"
: "${GCP_PROJECT_ID:?GCP_PROJECT_ID not set}"

HOST_DIR="$(pwd -W 2>/dev/null || pwd)"
mkdir -p data/checkpoints

MSYS_NO_PATHCONV=1 docker run --rm --name paysim-spark --network paysim \
  -v "${HOST_DIR}/streaming:/opt/app" \
  -v "${HOST_DIR}/data/checkpoints:/opt/checkpoints" \
  -v "${PAYSIM_SA_KEY_PATH}:/opt/secrets/sa.json:ro" \
  -e GOOGLE_APPLICATION_CREDENTIALS=/opt/secrets/sa.json \
  -e GCP_PROJECT_ID -e BQ_RAW_DATASET \
  -e KAFKA_BOOTSTRAP_INTERNAL -e KAFKA_TOPIC_TRANSACTIONS \
  -e STREAM_WINDOW -e STREAM_WATERMARK -e STREAM_MAX_OFFSETS_PER_TRIGGER \
  "$SPARK_IMAGE" /opt/spark/bin/spark-submit \
    --master "local[*]" \
    --driver-memory 2g \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.41.0 \
    /opt/app/velocity_stream.py
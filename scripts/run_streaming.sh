#!/usr/bin/env bash
# Runs the Spark streaming job in Docker on the paysim network. Load .env first.
set -euo pipefail
: "${SPARK_IMAGE:?SPARK_IMAGE not set - run: set -a; source .env; set +a}"
: "${KAFKA_BOOTSTRAP_INTERNAL:?KAFKA_BOOTSTRAP_INTERNAL not set}"

# Windows Git Bash needs C:/... style paths for Docker mounts; macOS/Linux use pwd as-is
HOST_DIR="$(pwd -W 2>/dev/null || pwd)"

MSYS_NO_PATHCONV=1 docker run --rm --name paysim-spark --network paysim \
  -v "${HOST_DIR}/streaming:/opt/app" \
  -e KAFKA_BOOTSTRAP_INTERNAL -e KAFKA_TOPIC_TRANSACTIONS \
  -e STREAM_WINDOW -e STREAM_WATERMARK -e STREAM_MAX_OFFSETS_PER_TRIGGER \
  "$SPARK_IMAGE" /opt/spark/bin/spark-submit \
    --master "local[*]" \
    --driver-memory 2g \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    /opt/app/velocity_stream.py
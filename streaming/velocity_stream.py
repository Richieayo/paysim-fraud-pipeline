"""Kafka -> Spark -> BigQuery: every raw event, plus hourly inflow per receiving account."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_INTERNAL"]
TOPIC = os.environ["KAFKA_TOPIC_TRANSACTIONS"]
PROJECT = os.environ["GCP_PROJECT_ID"]
DATASET = os.environ.get("BQ_RAW_DATASET", "paysim_raw")
WINDOW = os.environ.get("STREAM_WINDOW", "1 hour")
WATERMARK = os.environ.get("STREAM_WATERMARK", "2 hours")
MAX_OFFSETS = os.environ.get("STREAM_MAX_OFFSETS_PER_TRIGGER", "250000")
CHECKPOINTS = "/opt/checkpoints"  # mounted from data/checkpoints on the host

MONEY = T.DecimalType(18, 2)  # exact decimals for money, never DOUBLE

SCHEMA = T.StructType([
    T.StructField("step", T.IntegerType()),
    T.StructField("type", T.StringType()),
    T.StructField("amount", MONEY),
    T.StructField("nameOrig", T.StringType()),
    T.StructField("oldbalanceOrg", MONEY),
    T.StructField("newbalanceOrig", MONEY),
    T.StructField("nameDest", T.StringType()),
    T.StructField("oldbalanceDest", MONEY),
    T.StructField("newbalanceDest", MONEY),
    T.StructField("isFraud", T.IntegerType()),
    T.StructField("isFlaggedFraud", T.IntegerType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("produced_at", T.StringType()),
])

spark = (
    SparkSession.builder.appName("paysim-stream")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "6")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def read_transactions():
    """Each streaming query gets its own Kafka reader and its own progress (checkpoint)."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .load()
    )
    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select("t.*", "kafka_partition", "kafka_offset")
        .withColumn("step", F.col("step").cast("long"))
        .withColumn("isFraud", F.col("isFraud").cast("long"))
        .withColumn("isFlaggedFraud", F.col("isFlaggedFraud").cast("long"))
        .withColumn("event_time", F.col("event_time").cast("timestamp"))
        .withColumn("produced_at", F.col("produced_at").cast("timestamp"))
        .filter(F.col("event_time").isNotNull() & F.col("nameDest").isNotNull())
    )


def write_bq(df, table: str) -> None:
    (
        df.write.format("bigquery")
        .option("writeMethod", "direct")      # BigQuery Storage Write API, no staging bucket
        .option("parentProject", PROJECT)
        .mode("append")
        .save(f"{PROJECT}.{DATASET}.{table}")
    )


def write_raw(batch_df, batch_id):
    batch_df = batch_df.withColumn("ingested_at", F.current_timestamp()).persist()
    n = batch_df.count()
    if n:
        write_bq(batch_df, "transactions")
    print(f"[raw] batch {batch_id}: {n:,} events written")
    batch_df.unpersist()


def write_velocity(batch_df, batch_id):
    batch_df = batch_df.withColumn("ingested_at", F.current_timestamp()).persist()
    n = batch_df.count()
    if n:
        write_bq(batch_df, "dest_velocity_hourly")
        total = batch_df.agg(F.sum("tx_count")).first()[0]
        print(f"[velocity] batch {batch_id}: {n:,} account-hours, {total:,} transactions written")
    else:
        print(f"[velocity] batch {batch_id}: no windows finalised yet")
    batch_df.unpersist()


# Query 1: every event, no watermark, so late arrivals are kept
raw_query = (
    read_transactions().writeStream
    .foreachBatch(write_raw)
    .option("checkpointLocation", f"{CHECKPOINTS}/raw")
    .trigger(processingTime="10 seconds")
    .start()
)

# Query 2: hourly inflow per receiver, emitted once the watermark closes each window
velocity = (
    read_transactions().withWatermark("event_time", WATERMARK)
    .groupBy(F.window("event_time", WINDOW).alias("w"), F.col("nameDest"))
    .agg(
        F.count("*").alias("tx_count"),
        F.sum("amount").alias("total_amount"),
        F.max("amount").alias("max_amount"),
        F.sum(F.when(F.col("type") == "TRANSFER", 1).otherwise(0)).cast("long").alias("transfer_count"),
        F.sum(F.when(F.col("type") == "CASH_OUT", 1).otherwise(0)).cast("long").alias("cash_out_count"),
        F.sum("isFraud").alias("fraud_count"),
    )
    .select(
        F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
        "nameDest", "tx_count", "total_amount", "max_amount",
        "transfer_count", "cash_out_count", "fraud_count",
    )
)
velocity_query = (
    velocity.writeStream.outputMode("append")
    .foreachBatch(write_velocity)
    .option("checkpointLocation", f"{CHECKPOINTS}/velocity")
    .trigger(processingTime="10 seconds")
    .start()
)

spark.streams.awaitAnyTermination()
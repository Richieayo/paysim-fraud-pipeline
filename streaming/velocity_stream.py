"""Read PaySim from Kafka, enforce a schema, and count hourly inflows per receiving account."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_INTERNAL"]
TOPIC = os.environ["KAFKA_TOPIC_TRANSACTIONS"]
WINDOW = os.environ.get("STREAM_WINDOW", "1 hour")
WATERMARK = os.environ.get("STREAM_WATERMARK", "2 hours")
MAX_OFFSETS = os.environ.get("STREAM_MAX_OFFSETS_PER_TRIGGER", "250000")

SCHEMA = T.StructType([
    T.StructField("step", T.IntegerType()),
    T.StructField("type", T.StringType()),
    T.StructField("amount", T.DoubleType()),
    T.StructField("nameOrig", T.StringType()),
    T.StructField("oldbalanceOrg", T.DoubleType()),
    T.StructField("newbalanceOrig", T.DoubleType()),
    T.StructField("nameDest", T.StringType()),
    T.StructField("oldbalanceDest", T.DoubleType()),
    T.StructField("newbalanceDest", T.DoubleType()),
    T.StructField("isFraud", T.IntegerType()),
    T.StructField("isFlaggedFraud", T.IntegerType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("produced_at", T.StringType()),
])

spark = (
    SparkSession.builder.appName("paysim-velocity")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "6")  # small machine, small data per batch
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", MAX_OFFSETS)
    .load()
)

transactions = (
    raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"))
    .select("t.*")
    .withColumn("event_time", F.col("event_time").cast("timestamp"))
    .withColumn("produced_at", F.col("produced_at").cast("timestamp"))
    .filter(F.col("event_time").isNotNull() & F.col("nameDest").isNotNull())  # drop rows that broke the contract
)

velocity = (
    transactions.withWatermark("event_time", WATERMARK)
    .groupBy(F.window("event_time", WINDOW).alias("w"), F.col("nameDest"))
    .agg(
        F.count("*").alias("tx_count"),
        F.sum("amount").alias("total_amount"),
        F.max("amount").alias("max_amount"),
        F.sum(F.when(F.col("type") == "TRANSFER", 1).otherwise(0)).alias("transfer_count"),
        F.sum(F.when(F.col("type") == "CASH_OUT", 1).otherwise(0)).alias("cash_out_count"),
        F.sum("isFraud").alias("fraud_count"),  # label kept for evaluation, not used to detect
    )
    .select(
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "nameDest", "tx_count", "total_amount", "max_amount",
        "transfer_count", "cash_out_count", "fraud_count",
    )
)


def report(batch_df, batch_id):
    """Day 5: print what each micro-batch finalised. Day 6 swaps this for a BigQuery write."""
    batch_df.persist()
    n = batch_df.count()
    if n == 0:
        print(f"batch {batch_id}: no windows finalised yet")
    else:
        s = batch_df.agg(F.sum("tx_count"), F.min("window_start"), F.max("window_end")).first()
        print(f"batch {batch_id}: {n:,} account-hours finalised, {s[0]:,} transactions, "
              f"windows {s[1]} to {s[2]}")
        batch_df.orderBy(F.desc("tx_count")).show(5, truncate=False)
    batch_df.unpersist()


query = (
    velocity.writeStream.outputMode("append")  # only finalised windows, each written once
    .foreachBatch(report)
    .option("checkpointLocation", "/tmp/checkpoints/velocity")
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination()
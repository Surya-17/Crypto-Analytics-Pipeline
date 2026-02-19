"""
This Spark Structured Streaming job reads raw trade events from Kafka topic
`coinbase_trades_raw`, parses JSON using a shared schema module, performs basic
data quality + deduplication, and writes micro-batches to Postgres.

Kafka learning note:
- Spark acts as a Kafka consumer here.
- `startingOffsets=latest` means it starts from new events, not historical backlog.
- Checkpointing stores progress/metadata so restarts continue safely.
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp

# Step 1: Allow importing from spark/schemas when running via spark-submit.
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
SPARK_DIR = os.path.dirname(CURRENT_DIR)
if SPARK_DIR not in sys.path:
    sys.path.append(SPARK_DIR)

from schemas.coinbase_trade_schema import coinbase_trade_schema

# Step 2: Source settings (Kafka).
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "coinbase_trades_raw")

# Step 3: Sink settings (Postgres JDBC).
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "crypto")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

# Step 4: Structured Streaming checkpoint directory for state + Kafka offsets.
# Spark uses this to resume where it left off after restarts.
CHECKPOINT_PATH = "./spark_checkpoints/raw_trades_to_pg"
TARGET_TABLE = "raw_trades"

# Step 5: Create Spark session.
# Small shuffle partitions are easier/faster for local learning workloads.
spark = (
    SparkSession.builder.appName("CoinbaseTradesToPostgres")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Step 6: Read stream from Kafka.
# Kafka records include key/value as bytes; we parse value below.
# startingOffsets=latest means consume only new records after this job starts.
raw_kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

# Step 7: Parse JSON payload into typed columns using the shared schema module.
parsed_df = (
    raw_kafka_df.selectExpr("CAST(value AS STRING) AS json_value")
    .select(from_json(col("json_value"), coinbase_trade_schema).alias("data"))
    .select("data.*")
    .filter(col("type") == "match")
)

# Step 8: Clean and normalize records before writing.
clean_df = (
    parsed_df.select(
        col("trade_id").cast("long").alias("trade_id"),
        col("product_id").alias("product_id"),
        col("side").alias("side"),
        col("price").cast("decimal(18,8)").alias("price"),
        col("size").cast("decimal(18,8)").alias("size"),
        col("time").alias("source_time_raw"),
        to_timestamp(col("time")).alias("trade_time"),
        to_timestamp(col("_ingest_time")).alias("ingest_time"),
        col("maker_order_id").alias("maker_order_id"),
        col("taker_order_id").alias("taker_order_id"),
        col("sequence").cast("long").alias("sequence"),
    )
    # Drop records missing required analytics keys.
    .dropna(subset=["trade_id", "product_id", "trade_time"])
    # Stateful dedupe in stream to avoid repeated writes for same trade_id.
    # Learning note: without watermark, dedupe state can grow over very long runs.
    .dropDuplicates(["trade_id"])
)

jdbc_url = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


def write_to_postgres(batch_df, batch_id):
    """
    Step 9: Write one Spark micro-batch to Postgres.

    Spark streaming executes this function for each micro-batch.
    foreachBatch is used because JDBC is typically handled in batch writes.
    """
    if batch_df.isEmpty():
        return

    (
        batch_df.drop("source_time_raw")
        .write.format("jdbc")
        .mode("append")
        .option("url", jdbc_url)
        .option("dbtable", TARGET_TABLE)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .save()
    )


# Step 10: Start streaming query.
# outputMode=append writes only new rows each trigger cycle.
# checkpointLocation stores offsets/state for exactly-once-like progression.
query = (
    clean_df.writeStream.foreachBatch(write_to_postgres)
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

# Step 11: Keep query active until manually stopped (Ctrl+C).
query.awaitTermination()

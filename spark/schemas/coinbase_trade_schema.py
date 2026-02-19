"""
This schema module defines how Spark should parse JSON messages pulled from Kafka.
Keeping schema in a dedicated file avoids inline clutter and makes schema changes
auditable and reusable across multiple jobs.
"""

from pyspark.sql.types import LongType, StringType, StructField, StructType

# Schema-on-read for raw Coinbase match events.
coinbase_trade_schema = StructType(
    [
        StructField("type", StringType(), True),
        StructField("trade_id", LongType(), True),
        StructField("product_id", StringType(), True),
        StructField("side", StringType(), True),
        StructField("price", StringType(), True),
        StructField("size", StringType(), True),
        StructField("time", StringType(), True),
        StructField("maker_order_id", StringType(), True),
        StructField("taker_order_id", StringType(), True),
        StructField("sequence", LongType(), True),
        StructField("_ingest_time", StringType(), True),
    ]
)

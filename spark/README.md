# This Spark README explains how the streaming job consumes Kafka records,
# applies schema-on-read parsing, deduplicates trades, and writes to Postgres.

# Spark Streaming Job

This module consumes `coinbase_trades_raw` from Kafka, parses Coinbase match events, deduplicates by `trade_id`, and writes raw trades into Postgres table `raw_trades`.

## Run from project root (PowerShell)

```powershell
spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 `
  .\spark\src\stream_trades_to_postgres.py
```

## Notes

- Checkpoint path: `./spark_checkpoints/raw_trades_to_pg`
- Topic: `coinbase_trades_raw`
- Postgres target table: `raw_trades`

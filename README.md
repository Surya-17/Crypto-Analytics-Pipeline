# This README explains the full learning pipeline end-to-end: where trades come from,
# how Kafka is used as the streaming buffer, how Spark transforms the data, and how
# Postgres stores a clean raw table for downstream BI tools like Tableau.

# crypto-streaming-pipeline

A local, GitHub-ready data engineering project that streams live Coinbase BTC-USD trades into Kafka, transforms them with Spark Structured Streaming, and stores them in Postgres for downstream analytics (Tableau later).

## Architecture

Coinbase Exchange WebSocket (`matches`) -> Kafka topic `coinbase_trades_raw` -> Spark Structured Streaming -> Postgres `raw_trades` -> Tableau (future)

## Project Structure

```text
crypto-streaming-pipeline/
  README.md
  docker-compose.yml
  .gitignore
  .env.example
  sql/001_create_tables.sql
  producer/requirements.txt
  producer/src/coinbase_to_kafka.py
  spark/README.md
  spark/schemas/coinbase_trade_schema.py
  spark/src/stream_trades_to_postgres.py
  scripts/create_topic.ps1
  scripts/consume_topic.ps1
```

## Prerequisites

- Docker Desktop
- Python 3.10+
- Apache Spark 3.5.x with `spark-submit` on PATH
- PowerShell

## 1) Start infrastructure

```powershell
docker compose up -d
```

This starts:
- Zookeeper on `localhost:2181`
- Kafka on `localhost:9092`
- Postgres on `localhost:5432` (`crypto/postgres/postgres`)

## 2) Create Kafka topic

```powershell
.\scripts\create_topic.ps1
```

Optionally pass a topic:

```powershell
.\scripts\create_topic.ps1 -Topic coinbase_trades_raw
```

## 3) Run Coinbase producer

```powershell
cd .\producer
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r .\requirements.txt
python .\src\coinbase_to_kafka.py
```

Expected behavior:
- Subscribes to Coinbase `matches` for `BTC-USD`
- Produces JSON messages to Kafka topic `coinbase_trades_raw`
- Logs heartbeat every ~5 seconds with latest trade id and price

## 4) Run Spark stream job

From repo root in a second terminal:

```powershell
spark-submit `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 `
  .\spark\src\stream_trades_to_postgres.py
```

Spark job behavior:
- Reads `coinbase_trades_raw` from Kafka (`startingOffsets=latest`)
- Parses payload with schema from `spark/schemas/coinbase_trade_schema.py`
- Filters `type == "match"`
- Casts and normalizes fields (`trade_time`, `ingest_time`, numeric `price`/`size`)
- Drops bad records with null critical fields
- Deduplicates by `trade_id`
- Writes micro-batches to Postgres `raw_trades` with checkpointing

Checkpoint location:
- `./spark_checkpoints/raw_trades_to_pg`

## 5) Validate data in Postgres

```powershell
docker compose exec postgres psql -U postgres -d crypto -c "SELECT COUNT(*) FROM raw_trades;"
```

Inspect latest rows:

```powershell
docker compose exec postgres psql -U postgres -d crypto -c "SELECT trade_id, product_id, price, size, trade_time FROM raw_trades ORDER BY trade_time DESC LIMIT 10;"
```

## 6) Optional Kafka sanity check

```powershell
.\scripts\consume_topic.ps1 -MaxMessages 5
```

## Security and config hygiene

- Keep secrets out of git.
- Use `.env.example` as a template; do not commit `.env`.
- `.gitignore` excludes virtual environments, checkpoints, and local env files.

## Tableau (next step)

Tableau will connect directly to Postgres (`localhost:5432`, db `crypto`) in a later phase. This repo intentionally stops at the raw ingestion pipeline.

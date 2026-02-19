<#
This script creates the Kafka topic used by the producer and Spark job, then lists
all topics so you can verify setup quickly.

Kafka learning note:
- A topic is the named stream where producers write and consumers read.
- Partition count controls parallelism potential.
- Replication factor controls fault tolerance (1 is fine for local learning).
#>

param(
    # Topic name to create.
    [string]$Topic = "coinbase_trades_raw",
    # Number of partitions in topic.
    [int]$Partitions = 1,
    # Number of replicas per partition (single-node local setup -> 1).
    [int]$ReplicationFactor = 1
)

Write-Host "Creating topic $Topic on broker kafka:29092"

# Execute topic creation inside the Kafka container so internal broker DNS works.
docker compose exec kafka kafka-topics `
  --bootstrap-server kafka:29092 `
  --create `
  --if-not-exists `
  --topic $Topic `
  --partitions $Partitions `
  --replication-factor $ReplicationFactor

Write-Host "Listing topics"
# List topics to confirm that creation succeeded.
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --list

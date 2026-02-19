<#
This script reads a small sample of messages from a Kafka topic for debugging.
It helps confirm that the producer is publishing and data is landing in Kafka.
#>

param(
    # Topic to consume from.
    [string]$Topic = "coinbase_trades_raw",
    # Stop after N messages so the script does not run forever.
    [int]$MaxMessages = 10
)

Write-Host "Consuming up to $MaxMessages messages from $Topic"

# Consume from beginning for quick inspection in learning/local environments.
docker compose exec kafka kafka-console-consumer `
  --bootstrap-server kafka:29092 `
  --topic $Topic `
  --from-beginning `
  --max-messages $MaxMessages

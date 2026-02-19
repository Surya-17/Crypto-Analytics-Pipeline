"""
This producer connects to the Coinbase WebSocket feed, filters to trade execution
messages (type="match"), adds an ingestion timestamp, and publishes each event to
Kafka topic `coinbase_trades_raw`.

Kafka learning note:
- A topic is a durable log of events.
- This producer is a writer to that log.
- Each message key is trade_id (when present), which helps partition routing and
  makes downstream processing easier to reason about.
"""

import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone

import websockets
from confluent_kafka import Producer
from dotenv import load_dotenv

# Step 1: Load optional local .env values (safe defaults are defined below too).
load_dotenv()

# Step 2: Define runtime config.
# These let you keep code constant while changing environments through .env.
WS_URL = "wss://ws-feed.exchange.coinbase.com"
TOPIC = os.getenv("KAFKA_TOPIC", "coinbase_trades_raw")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
PRODUCTS = [p.strip() for p in os.getenv("COINBASE_PRODUCTS", "BTC-USD").split(",") if p.strip()]

# Step 3: Enable structured logs for easier debugging and learning.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("coinbase_producer")


def delivery_report(err, msg):
    """
    Step 8 callback: Kafka client invokes this after delivery succeeds/fails.
    If this logs errors repeatedly, check broker availability/topic existence.
    """
    if err is not None:
        logger.error("Kafka delivery failed: %s", err)


def make_producer() -> Producer:
    """
    Step 4: Create a Kafka producer.

    Kafka config notes:
    - bootstrap.servers: initial broker endpoints client connects to.
    - enable.idempotence: avoids duplicate writes during retries.
    - acks=all: waits for full acknowledgment from in-sync replicas.
    - retries: retry transient failures.
    - linger.ms: short batching delay for better throughput.
    """
    return Producer(
        {
            # Host-side bootstrap endpoint exposed by Docker.
            "bootstrap.servers": BOOTSTRAP,
            # Idempotence reduces duplicate records during retries.
            "enable.idempotence": True,
            # Require full in-sync acknowledgement for stronger durability.
            "acks": "all",
            # Retry transient broker/network failures.
            "retries": 10,
            # Small batching window improves throughput slightly.
            "linger.ms": 25,
            "client.id": "coinbase-matches-producer",
        }
    )


async def stream_matches() -> None:
    """
    Main loop: WebSocket -> filter -> enrich -> Kafka produce.
    This is the core "ingestion" stage of the pipeline.
    """
    producer = make_producer()

    # Step 5: Coinbase subscription request for executed trades ("matches").
    subscribe_msg = {
        "type": "subscribe",
        "product_ids": PRODUCTS,
        "channels": ["matches"],
    }

    # Exponential backoff reset on successful connection.
    reconnect_delay_seconds = 1

    while True:
        try:
            # Step 6: Open WebSocket connection and subscribe.
            logger.info("Connecting to Coinbase WebSocket: %s", WS_URL)
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                await ws.send(json.dumps(subscribe_msg))
                logger.info("Subscribed to channels=matches product_ids=%s", PRODUCTS)

                # Heartbeat tracks latest event every ~5 seconds.
                last_heartbeat = time.monotonic()
                reconnect_delay_seconds = 1
                latest_trade_id = None
                latest_price = None

                while True:
                    # Step 7: Receive one websocket frame and decode JSON.
                    raw_message = await ws.recv()
                    payload = json.loads(raw_message)

                    # Ignore non-trade messages such as subscription acknowledgements.
                    if payload.get("type") != "match":
                        continue

                    # Step 7a: Enrich event with ingestion time.
                    # This helps compare source event time vs receive time latency.
                    payload["_ingest_time"] = datetime.now(timezone.utc).isoformat()

                    latest_trade_id = payload.get("trade_id")
                    latest_price = payload.get("price")

                    # Step 8: Produce event to Kafka.
                    # Kafka key helps keep same-key records on the same partition.
                    # Here trade_id is a natural key for deterministic routing.
                    trade_key = str(latest_trade_id) if latest_trade_id is not None else None
                    producer.produce(
                        topic=TOPIC,
                        key=trade_key.encode("utf-8") if trade_key else None,
                        value=json.dumps(payload).encode("utf-8"),
                        on_delivery=delivery_report,
                    )

                    # Important Kafka client detail:
                    # produce() is asynchronous. poll() serves IO/events/callbacks.
                    # Without poll(), internal queue can fill and callbacks never run.
                    producer.poll(0)

                    # Periodic status log to confirm streaming health.
                    now = time.monotonic()
                    if now - last_heartbeat >= 5:
                        logger.info(
                            "Heartbeat topic=%s latest_trade_id=%s latest_price=%s",
                            TOPIC,
                            latest_trade_id,
                            latest_price,
                        )
                        last_heartbeat = now

        except Exception as exc:
            # Step 9: Retry with exponential backoff on connection/IO failures.
            logger.exception("WebSocket loop failed: %s", exc)
            logger.info("Reconnecting in %s seconds", reconnect_delay_seconds)
            await asyncio.sleep(reconnect_delay_seconds)
            reconnect_delay_seconds = min(reconnect_delay_seconds * 2, 30)
        finally:
            # Step 10: Flush pending Kafka records before next reconnect cycle.
            # This reduces data loss risk on transient disconnects.
            producer.flush(5)


if __name__ == "__main__":
    asyncio.run(stream_matches())

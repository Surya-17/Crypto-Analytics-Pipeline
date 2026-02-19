"""
Legacy reference producer kept in this folder from earlier iterations.
The active producer used by this project is `producer/src/coinbase_to_kafka.py`.
This file remains for learning/comparison and now includes clearer comments.
"""

import asyncio
import json
import os
import time
from datetime import datetime, timezone

import websockets
from confluent_kafka import Producer

WS_URL = "wss://ws-feed.exchange.coinbase.com"
TOPIC = os.getenv("KAFKA_TOPIC", "coinbase_trades_raw")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
PRODUCTS = os.getenv("COINBASE_PRODUCTS", "BTC-USD").split(",")


def delivery_report(err, msg):
    """Called when Kafka client finishes delivery attempt."""
    if err is not None:
        print(f"[KAFKA] Delivery failed: {err}")


def make_producer() -> Producer:
    """Create Kafka producer with safe local retry settings."""
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "enable.idempotence": True,
            "acks": "all",
            "retries": 5,
            "linger.ms": 10,
        }
    )


async def run():
    """Read Coinbase matches and write them to Kafka in a loop."""
    producer = make_producer()

    subscribe_msg = {
        "type": "subscribe",
        "product_ids": [x.strip() for x in PRODUCTS if x.strip()],
        "channels": ["matches"],
    }

    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                await ws.send(json.dumps(subscribe_msg))
                print(f"[WS] Connected. Subscribed to {subscribe_msg['product_ids']} channel=matches")
                last_print = time.time()

                while True:
                    raw = await ws.recv()
                    data = json.loads(raw)

                    # Keep only trade execution events.
                    if data.get("type") != "match":
                        continue

                    # Add ingestion timestamp for downstream latency tracking.
                    data["_ingest_time"] = datetime.now(timezone.utc).isoformat()

                    # Kafka key set to trade_id when present.
                    key = str(data.get("trade_id", ""))

                    producer.produce(
                        TOPIC,
                        key=key.encode("utf-8") if key else None,
                        value=json.dumps(data).encode("utf-8"),
                        on_delivery=delivery_report,
                    )
                    producer.poll(0)

                    # Periodic heartbeat to confirm stream health.
                    if time.time() - last_print > 5:
                        print(
                            f"[WS->KAFKA] Streaming... latest trade_id={data.get('trade_id')} "
                            f"price={data.get('price')}"
                        )
                        last_print = time.time()

        except Exception as exc:
            print(f"[ERROR] {exc} - reconnecting in 3s...")
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(run())

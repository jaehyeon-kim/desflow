"""Sends three orders to the Kafka topic shop-orders, while the shop runs.

Needs the kafka extra and a broker: odctl up kafka-lite.
Run it with: python send_orders.py
"""

import asyncio
import json
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer


async def send_orders():
    producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
    await producer.start()
    try:
        for number in range(1, 4):
            placed_at = datetime.now(timezone.utc).isoformat()
            order = {"order_id": f"A-{number}", "items": number, "placed_at": placed_at}
            await producer.send_and_wait("shop-orders", json.dumps(order).encode())
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(send_orders())

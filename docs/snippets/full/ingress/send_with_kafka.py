"""Sends one new arrival rate to the shop of the Kafka example, while it runs.

Needs the kafka extra and a broker: odctl up kafka-lite.
Run it with: python send_with_kafka.py
"""

import asyncio
import json


# --8<-- [start:kafka]
async def send_with_kafka(rate: float) -> None:
    """A JSON object with path and value, to the topic KafkaIngress reads."""
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(bootstrap_servers="127.0.0.1:9092")
    await producer.start()
    try:
        message = {"path": "Shop.arrival.orders.rate", "value": rate}
        await producer.send_and_wait("sim-config", json.dumps(message).encode())
    finally:
        await producer.stop()


# --8<-- [end:kafka]

if __name__ == "__main__":
    asyncio.run(send_with_kafka(1.5))

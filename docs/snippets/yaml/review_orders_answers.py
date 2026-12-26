"""Answers the requests of review_orders_kafka.yaml. Start it before the simulation, and
stop it with Ctrl+C. Run it with: python review_orders_answers.py"""

import asyncio
import json
import os

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from review_orders_logic import review

SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


async def main() -> None:
    requests = AIOKafkaConsumer("review-requests", bootstrap_servers=SERVERS)
    answers = AIOKafkaProducer(bootstrap_servers=SERVERS)
    await requests.start()
    await answers.start()
    print("Waiting for requests", flush=True)
    try:
        async for message in requests:
            request = json.loads(message.value)
            answer = {"id": request["id"], "value": review(request)}
            await answers.send_and_wait("review-answers", json.dumps(answer).encode())
    finally:
        await requests.stop()
        await answers.stop()


if __name__ == "__main__":
    asyncio.run(main())

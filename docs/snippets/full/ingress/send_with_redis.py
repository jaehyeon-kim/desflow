"""Sends one new arrival rate to the shop of the Redis example, while it runs.

Needs the redis extra and a server: odctl up valkey.
Run it with: python send_with_redis.py
"""

import asyncio
import json


# --8<-- [start:redis]
async def send_with_redis(rate: float) -> None:
    """The same JSON object, published to the channel RedisIngress subscribes to."""
    import redis.asyncio as redis

    client = redis.from_url("redis://user:password@127.0.0.1:6379/0")
    message = {"path": "Shop.arrival.orders.rate", "value": rate}
    await client.publish("simulation_params", json.dumps(message))
    await client.aclose()


# --8<-- [end:redis]

if __name__ == "__main__":
    asyncio.run(send_with_redis(1.5))

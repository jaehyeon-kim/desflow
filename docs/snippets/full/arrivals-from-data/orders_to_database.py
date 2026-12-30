"""Writes three recorded orders to a table called orders, which queried_orders replays.

Needs the postgres extra, a database (odctl up postgres), and no table orders yet.
Run it with: python orders_to_database.py
"""

import asyncio
from datetime import datetime, timezone

import asyncpg

ORDERS = [
    (datetime(2027, 1, 4, 9, 0, 5, tzinfo=timezone.utc), "A1001", "medium"),
    (datetime(2027, 1, 4, 9, 0, 7, tzinfo=timezone.utc), "A1002", "small"),
    (datetime(2027, 1, 4, 9, 0, 30, tzinfo=timezone.utc), "A1003", "large"),
]


async def write_orders():
    database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
    try:
        await database.execute(
            "CREATE TABLE orders (placed_at timestamptz, order_id text, size text)"
        )
        await database.executemany("INSERT INTO orders VALUES ($1, $2, $3)", ORDERS)
    finally:
        await database.close()


if __name__ == "__main__":
    asyncio.run(write_orders())

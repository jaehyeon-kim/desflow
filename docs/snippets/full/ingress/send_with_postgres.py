"""Sends one new arrival rate to the shop of the PostgreSQL example, while it runs.

Needs the postgres extra and a database: odctl up postgres.
Run it with: python send_with_postgres.py
"""

import asyncio
import json


# --8<-- [start:postgres]
async def send_with_postgres(rate: float) -> None:
    """A row in the table PostgresIngress polls; value is JSON text."""
    import asyncpg

    conn = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
    try:
        await conn.execute(
            "INSERT INTO simulation_params (path, value) VALUES ($1, $2)",
            "Shop.arrival.orders.rate",
            json.dumps(rate),
        )
    finally:
        await conn.close()


# --8<-- [end:postgres]

if __name__ == "__main__":
    asyncio.run(send_with_postgres(1.5))

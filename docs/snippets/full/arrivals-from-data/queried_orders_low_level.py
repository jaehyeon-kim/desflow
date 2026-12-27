"""The recorded orders of a database table, each packed by one packer, low-level API.

Needs the postgres extra, a database (odctl up postgres), and the table that
orders_to_database.py writes.
Run it with: python queried_orders_low_level.py
"""

import asyncio
from datetime import datetime, timezone

import asyncpg

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
    read_trace,
)

PARAMS = SimParameter(
    sim_id="Shop",
    service={"packing": DistributionConfig(dist="triangular", low=1, mode=2, high=3)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=2)},
)


# --8<-- [start:query]
async def rows_of_query():
    """The orders of one day, by the time they were placed."""
    database = await asyncpg.connect("postgresql://user:password@127.0.0.1:5432/odctl")
    try:
        found = await database.fetch(
            "SELECT placed_at, order_id, items FROM orders "
            "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
        )
    finally:
        await database.close()
    return [dict(row) for row in found]


# --8<-- [end:query]


def pack(env, sampler, packers, key, task_id, fields):
    """One order: it waits for a packer, is packed, and keeps the fields of its row."""
    path = "Shop.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack", instance=task_id)

    step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started("pack", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path)))
        publish({"event_type": "order_packed", **fields})
        env.stats.task_finished("pack", task_id)


# --8<-- [start:replay]
def replay(env, sampler, packers, rows):
    """Starts each order at its own date and time."""
    first = env.start_datetime
    kept = ["order_id", "items"]
    for row in read_trace(
        rows, time="placed_at", unit="timestamp", start=first, fields=kept
    ):
        yield env.timeout(row.time - env.now)
        key = f"queried-{row.number}"
        env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))


# --8<-- [end:replay]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    rows = asyncio.run(rows_of_query())
    return [env.process(replay(env, sampler, packers, rows))]


app = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=42,
    # The moment that is second 0 of the run
    logical_start_time=datetime(2027, 1, 4, 9, tzinfo=timezone.utc),
)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=120)

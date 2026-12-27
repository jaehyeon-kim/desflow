"""The recorded orders of a Parquet file on object storage, low-level API.

Needs the parquet extra, SeaweedFS (odctl up seaweedfs), and the file that
orders_to_storage.py writes.
Run it with: python stored_orders_low_level.py
"""

import pyarrow.parquet as pq
from pyarrow.fs import S3FileSystem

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


# --8<-- [start:cloud]
def rows_of_file(path):
    """The rows of a Parquet file on S3-compatible storage, here SeaweedFS."""
    storage = S3FileSystem(
        access_key="user",
        secret_key="password",
        endpoint_override="127.0.0.1:8333",
        scheme="http",
    )
    return pq.read_table(path, filesystem=storage).to_pylist()


# --8<-- [end:cloud]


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
    """Starts each order at its own time, in seconds from the start of the run."""
    for row in read_trace(rows, time="time", unit="s", fields=["order_id", "items"]):
        yield env.timeout(row.time - env.now)
        key = f"stored-{row.number}"
        env.process(pack(env, sampler, packers, key, row.number - 1, row.fields))


# --8<-- [end:replay]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    rows = rows_of_file("warehouse/orders.parquet")
    return [env.process(replay(env, sampler, packers, rows))]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=120)

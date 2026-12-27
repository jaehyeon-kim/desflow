"""A shop with settings that change per environment, low-level API.

Run it with: PACKERS=3 python environment_low_level.py
"""

import itertools
import logging
import os
from datetime import datetime, timedelta, timezone

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
)


def setting(name, default):
    """An environment variable, or the default when it is not set."""
    return os.environ.get(name, default)


SIM_ID = setting("SIM_ID", "Shop")
# --8<-- [start:log-level]
# What simulation.log_level sets in a blueprint. The environment and its
# connectors log under the same logger
logging.getLogger("desflow").setLevel(os.environ.get("SIM_LOG_LEVEL", "info").upper())
# --8<-- [end:log-level]
PARAMS = SimParameter(
    sim_id=SIM_ID,
    arrival={"orders": DistributionConfig(dist="exponential", mean=60)},
    service={"packing": DistributionConfig(dist="constant", value=90)},
    resources={
        "packers": CapacityConfig(current_cap=int(setting("PACKERS", "2")), max_cap=5)
    },
)


def pack(env, sampler, packers, key, task_id):
    """One order: it waits for a packer, is packed, and reports each step."""
    path = f"{SIM_ID}.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack", instance=task_id)

    step = {"path_id": path, "sim_id": SIM_ID, "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.task_queued("pack", task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started("pack", task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path)))
        publish({"event_type": "order_packed"})
        env.stats.task_finished("pack", task_id)


def orders(env, sampler, packers):
    gap = env.registry.get_config(f"{SIM_ID}.arrival.orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(pack(env, sampler, packers, f"orders-{task_id + 1}", task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, SIM_ID, "packers")
    return [env.process(orders(env, sampler, packers))]


app = SimulationContext(
    sim_id=SIM_ID,
    factor=float(setting("SIM_FACTOR", "0")),
    random_seed=42,
    # A day of history up to now, in Sydney time
    logical_start_time=datetime.now(timezone.utc) - timedelta(days=1),
    timezone=setting("SIM_TIMEZONE", "Australia/Sydney"),
    lag_interval="10 s",
    strict=False,
)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=setting("RUN_FOR", "1 hour"))

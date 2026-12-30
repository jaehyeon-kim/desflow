"""Check Against Theory: the shop of check_against_theory.yaml on the low-level API.

Measure it with:
desflow run check_against_theory_low_level.py --replications 10 --until 20000
"""

import os

from desflow import (
    CapacityConfig,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

# --8<-- [start:shop]
# An order every 1.33 s on average (rate 0.75) with one packer; RATE=1.5 with PACKERS=2
RATE = float(os.environ.get("RATE", "0.75"))
PACKERS = int(os.environ.get("PACKERS", "1"))
PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=RATE)},
    # 1 second on average
    service={"packing": DistributionConfig(dist="exponential", rate=1)},
    resources={"packers": CapacityConfig(current_cap=PACKERS, max_cap=4)},
)


def pack_order(env, sampler, packers, number):
    """One order: wait for a packer, then hold the packer while packing."""
    env.stats.task_queued("pack_order", number)
    with packers.request() as request:
        yield request
        env.stats.task_started("pack_order", number)
        packing = env.registry.get_config("Shop.service.packing")
        yield env.timeout(sampler.sample(packing))
    env.stats.task_finished("pack_order", number)


def orders(env, sampler, packers):
    """Starts one pack_order after each gap."""
    gaps = env.registry.get_config("Shop.arrival.orders")
    number = 0
    while True:
        yield env.timeout(sampler.sample(gaps))
        env.process(pack_order(env, sampler, packers, number))
        number += 1


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    return [env.process(orders(env, sampler, packers))]


# warmup: seconds left out of every measure, while the queue fills
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42, warmup=2000)
app.add_low_level(model)
# --8<-- [end:shop]

if __name__ == "__main__":
    app.run(until=20000)

"""Changes one entry of a mapping while the shop runs, low-level API: a medium box costs
more from 1 min, and large boxes are no longer sold from 2 min.

Run it with: python change_one_entry_low_level.py
"""

import logging

from desflow import ConsoleEgress, SimParameter, SimulationContext

PARAMS = SimParameter(
    sim_id="Shop",
    variables={"prices": {"small": 3.5, "medium": 2.0, "large": 4.0}},
)


def orders(env, sampler):
    """Three orders, one every 50 seconds."""
    # The random sequence that the blueprint draws from: 1 to 3 boxes of each size
    boxes = sampler.generator("tasks.place_order.vars.boxes.value")
    for task_id in range(3):
        yield env.timeout(50)
        prices = env.registry.get("Shop.variables.prices").value
        small, medium = int(boxes.integers(1, 4)), int(boxes.integers(1, 4))
        total = small * prices["small"] + medium * prices["medium"]
        value = {"prices": prices, "total": total}
        key = f"orders-{task_id + 1}"
        env.publish_event(key, value, task="place_order", instance=task_id)
        env.stats.task_finished("place_order", task_id)


# --8<-- [start:key]
def change_prices(env):
    yield env.timeout(60)
    env.registry.update("Shop.variables.prices", 2.5, key="medium")  # one entry
    yield env.timeout(60)
    env.registry.update("Shop.variables.prices", None, key="large")  # removes the entry


# --8<-- [end:key]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    env.process(change_prices(env))
    return [env.process(orders(env, sampler))]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=5)
app.add_low_level(model)

if __name__ == "__main__":
    # The records go to the log, which Python shows only when it is set up
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    app.add_egress(ConsoleEgress())
    app.run(until="3 min")

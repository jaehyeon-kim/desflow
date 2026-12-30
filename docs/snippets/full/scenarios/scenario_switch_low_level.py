"""An arrival that a scenario turns off and on, low-level API: the phone line closes.

Run it with: python scenario_switch_low_level.py
"""

import itertools

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    SimParameter,
    SimulationContext,
    Step,
    run_scenario,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        "web_orders": DistributionConfig(dist="exponential", mean=20),
        "phone_orders": DistributionConfig(dist="exponential", mean=20),
    },
)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    task_ids = itertools.count()  # one count for the orders of both arrivals

    def place_order(env, key):
        task_id = next(task_ids)
        value = {"event_type": "order_placed"}
        env.publish_event(key, value, task="place_order", instance=task_id)
        env.stats.task_finished("place_order", task_id)

    def web_orders(env):
        gap = env.registry.get_config("Shop.arrival.web_orders")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            place_order(env, f"web_orders-{number}")

    # --8<-- [start:switch]
    closed: set[str] = set()  # the names of the arrivals that are off

    def switch(names, on):
        """What an `activate` or `deactivate` step calls."""
        if on:
            closed.difference_update(names)
        else:
            closed.update(names)

    def phone_orders(env):
        gap = env.registry.get_config("Shop.arrival.phone_orders")
        number = 0
        while True:
            yield env.timeout(sampler.sample(gap))
            if "phone_orders" not in closed:
                number += 1
                place_order(env, f"phone_orders-{number}")

    STEPS = [
        Step(at="1 min", deactivate="phone_orders"),
        Step(at="2 min", activate="phone_orders"),
    ]
    env.process(run_scenario(env, STEPS, until=180, switch=switch))
    # --8<-- [end:switch]
    return [env.process(web_orders(env)), env.process(phone_orders(env))]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="3 min")

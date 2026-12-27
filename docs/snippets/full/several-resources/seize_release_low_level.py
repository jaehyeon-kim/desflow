"""Hold a unit between steps: an order asks for the picker, and gives it back when it is
packed. A supervisor frees the picker from the rush orders that hold it.

Run it with: python seize_release_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

ONE = CapacityConfig(current_cap=1, max_cap=1)
PARAMS = SimParameter(sim_id="Shop", resources={"picker": ONE, "bench": ONE})


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    picker = DynamicResource(env, "Shop", "picker")
    bench = DynamicResource(env, "Shop", "bench")

    # --8<-- [start:seize]
    rush_requests = []

    def order(env, key, rush):
        held = picker.request()  # asks for the picker, and keeps it across both steps
        if rush:
            rush_requests.append(held)
        yield held
        yield env.timeout(2)
        env.publish_event(key, {"event_type": "order_picked"})
        with bench.request() as request:
            yield request
            yield env.timeout(3)
        env.publish_event(key, {"event_type": "order_packed"})
        picker.release(held)  # gives the picker back when the packing ends

    def clear(env, key):
        # Frees the picker from every rush order that still holds it
        for held in list(picker.users):
            if held in rush_requests:
                picker.release(held)
        env.publish_event(key, {"event_type": "picker_cleared"})
        yield env.timeout(0)

    # --8<-- [end:seize]

    def orders(env):
        # The random stream that the YAML and the Builder file draw from
        stream = sampler.generator("arrivals.orders.attributes.rush")
        for number in itertools.count(1):
            yield env.timeout(4)
            env.process(order(env, f"orders-{number}", rush=stream.random() < 0.3))

    def supervisor(env):
        """Walks by every 15 s."""
        for number in itertools.count(1):
            yield env.timeout(15)
            env.process(clear(env, f"supervisor-{number}"))

    return [env.process(orders(env)), env.process(supervisor(env))]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="40 s")

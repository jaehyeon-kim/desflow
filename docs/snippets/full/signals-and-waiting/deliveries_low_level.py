"""Wait for Work That Already Runs: each packed order starts two deliveries, waits for the
label of its box, and is closed when both deliveries have ended.

Run it with: python deliveries_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop", resources={"vans": CapacityConfig(current_cap=1, max_cap=1)}
)


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(PARAMS)
    vans = DynamicResource(env, "Shop", "vans")
    delivery_ids = itertools.count(1)

    # --8<-- [start:spawn]
    def deliver(env, key):
        with vans.request() as request:
            yield request
            yield env.timeout(20)
        env.publish_event(key, {"event_type": "delivered"})

    deliveries = []

    def pack(env, key):
        """Two deliveries start for each packed order, and nobody waits for them."""
        yield env.timeout(3)  # the packing
        env.publish_event(key, {"event_type": "packed"})
        for _ in range(2):
            delivery = deliver(env, f"deliver-{next(delivery_ids)}")
            deliveries.append(env.process(delivery))

    # --8<-- [end:spawn]

    # --8<-- [start:child]
    def label_box(env, key, box):
        """Labels one box; its number is an argument."""
        yield env.timeout(3)
        labelled = {"event_type": "box_labelled", "box": box}
        env.publish_event(key, labelled)
        return labelled

    def sort(env, key):
        """Wait for the label of box 7, for 30 seconds at most."""
        child = env.process(label_box(env, key, box=7))
        yield child | env.timeout(30)
        # After the wait, child.triggered says whether the label is there, and
        # child.value is {"event_type": "box_labelled", "box": 7}
        env.publish_event(key, {"event_type": "sorted"})

    # --8<-- [end:child]

    # --8<-- [start:running]
    def close(env, key):
        """Wait until every delivery that still runs has ended."""
        yield env.all_of([one for one in deliveries if one.is_alive])
        env.publish_event(key, {"event_type": "closed"})

    # --8<-- [end:running]

    def order(env, key):
        yield from pack(env, key)
        yield from sort(env, key)
        yield from close(env, key)

    def orders(env):
        for number in itertools.count(1):
            yield env.timeout(60)
            env.process(order(env, f"orders-{number}"))

    env.process(orders(env))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="5 min")

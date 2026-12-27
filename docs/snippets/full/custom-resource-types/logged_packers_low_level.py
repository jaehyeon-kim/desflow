"""A resource type of your own, which keeps how long each request waited.

Run it with: python logged_packers_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    ResourceBase,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"orders": DistributionConfig(dist="exponential", rate=0.4)},
    resources={"packers": CapacityConfig(current_cap=1, max_cap=4)},
)


# --8<-- [start:class]
class LoggedPackers(ResourceBase):
    """A resource that keeps how long each request waited before it was granted."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.waits = []

    def _do_put(self, request):
        super()._do_put(request)
        if request.triggered:  # the request was granted just now
            self.waits.append(self.env.now - request.time)


# --8<-- [end:class]


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)

    # --8<-- [start:use]
    packers = LoggedPackers(env, "Shop", "packers")

    def pack_order(env, key):
        with packers.request() as request:
            yield request
            yield env.timeout(1.5)
            waited = packers.waits[-1]  # the wait that the class kept last
        env.publish_event(key, {"event_type": "order_packed", "waited": waited})

    # --8<-- [end:use]

    def orders(env):
        gap = env.registry.get_config("Shop.arrival.orders")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.process(pack_order(env, f"orders-{number}"))

    return [env.process(orders(env))]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="1 min")

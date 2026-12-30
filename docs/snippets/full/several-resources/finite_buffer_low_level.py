"""Little room between two machines: a machine that seals parcels, a belt with room for
three, and a machine that labels them. A parcel stays in the sealer until there is room on
the belt.

Run it with: python finite_buffer_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    # Means of 8, 6 and 7 seconds
    arrival={"parcels": DistributionConfig(dist="exponential", mean=8)},
    service={
        "sealing": DistributionConfig(dist="exponential", mean=6),
        "labelling": DistributionConfig(dist="exponential", mean=7),
    },
    resources={
        "sealer": CapacityConfig(current_cap=1, max_cap=1),
        "place": CapacityConfig(current_cap=3, max_cap=10),  # the room on the belt
        "labeller": CapacityConfig(current_cap=1, max_cap=1),
    },
)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    sealer = DynamicResource(env, "Shop", "sealer")
    place = DynamicResource(env, "Shop", "place")
    labeller = DynamicResource(env, "Shop", "labeller")

    def work(env, service):
        """The time of one parcel at a machine."""
        time = env.registry.get_config(f"Shop.service.{service}")
        return env.timeout(sampler.sample(time))

    # --8<-- [start:buffer]
    def parcel(env, key):
        sealing = sealer.request()
        yield sealing
        yield work(env, "sealing")
        env.publish_event(key, {"event_type": "sealed"})
        # The parcel stays in the sealer until a place on the belt is free
        waiting = place.request()
        yield waiting
        sealer.release(sealing)
        with labeller.request() as labelling:
            yield labelling
            place.release(waiting)  # the labeller has taken the parcel
            yield work(env, "labelling")
        env.publish_event(key, {"event_type": "labelled"})

    # --8<-- [end:buffer]

    def parcels(env):
        gap = env.registry.get_config("Shop.arrival.parcels")
        for number in itertools.count(1):
            yield env.timeout(sampler.sample(gap))
            env.process(parcel(env, f"parcels-{number}"))

    return [env.process(parcels(env))]


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model).with_stats("typical", interval="1 h")

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="8 h")

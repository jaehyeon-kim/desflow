"""A demand that follows the time of day, and a distance with limits.

The low-level form of named_generators.yaml. Run it with:
python named_generators_low_level.py
"""

import math

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    Sampler,
)

HOUR = 3600
DAY = 24 * HOUR

# --8<-- [start:tasks]
distance = DistributionConfig("lognormal", mean=2.5, std=0.9)
distance.stream = "tasks.read_shop.payload.distance_km"


def readings(env, sampler):
    for number in range(4):
        yield env.timeout(6 * HOUR)
        demand = 100 + 20 * math.sin(2 * math.pi * env.now / DAY)
        km = min(max(sampler.sample(distance), 1), 30)
        value = {"demand": round(demand, 1), "distance_km": round(km, 1)}
        env.publish_event(f"readings-{number + 1}", value, task="read_shop")


# --8<-- [end:tasks]

if __name__ == "__main__":
    env = DynamicRealtimeEnvironment(factor=0)
    env.setup_egress([ConsoleEgress(format="json")])
    env.process(readings(env, Sampler(seed=42)))
    env.run()
    env.teardown()

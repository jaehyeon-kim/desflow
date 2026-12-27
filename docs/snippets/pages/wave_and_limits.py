"""Choices, Numbers and Nulls: a demand that follows the time of day, and a distance with
limits, in Python.

The builder and the low-level version of docs/snippets/yaml/named_generators.yaml, with the
same values. Run it with: python docs/snippets/pages/wave_and_limits.py
"""

import math

from desflow import (
    DistributionConfig,
    DynamicRealtimeEnvironment,
    InMemoryEgress,
    Sampler,
    SimulationContext,
)
from desflow.values import Template

HOUR = 3600
DAY = 24 * HOUR

kept = InMemoryEgress()
app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_egress(kept)
app.add_arrival("readings", gap=6 * HOUR, max_events=4, spawn="read_shop")

# --8<-- [start:builder]
reading = Template(
    {
        # Orders an hour: 100 on average, most after 6 hours and fewest after 18
        "demand": {
            "gen": "wave",
            "base": 100,
            "amplitude": 20,
            "period": "1 day",
            "decimals": 1,
        },
        # The distance of a delivery, never below 1 km or above 30 km
        "distance_km": {
            "gen": "sample",
            "dist": "lognormal",
            "mean": 2.5,
            "std": 0.9,
            "clip": [1, 30],
            "decimals": 1,
        },
    },
    name="tasks.read_shop",
)


@app.task()
def read_shop(task_id):
    return reading


# --8<-- [end:builder]
app.run()

env = DynamicRealtimeEnvironment(factor=0)
low_level = InMemoryEgress()
env.setup_egress([low_level])
sampler = Sampler(seed=42)

# --8<-- [start:low-level]
distance = DistributionConfig("lognormal", mean=2.5, std=0.9)
distance.stream = "tasks.read_shop.payload.distance_km"


def readings():
    for number in range(4):
        yield env.timeout(6 * HOUR)
        demand = 100 + 20 * math.sin(2 * math.pi * env.now / DAY)
        km = min(max(sampler.sample(distance), 1), 30)
        value = {"demand": round(demand, 1), "distance_km": round(km, 1)}
        env.publish_event(f"readings-{number + 1}", value, task="read_shop")


env.process(readings())
# --8<-- [end:low-level]
env.run(until=DAY + 1)
env.teardown()


def values(sink):
    return [
        (row["demand"], row["distance_km"])
        for row in sink.table().to_pylist()
        if row.get("demand") is not None
    ]


print(values(kept))
assert len(values(kept)) == 4
assert values(kept) == values(low_level)

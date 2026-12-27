"""A demand that follows the time of day, and a distance with limits.

The builder form of named_generators.yaml. Run it with: python named_generators.py
"""

from desflow import ConsoleEgress, SimulationContext
from desflow.values import Template

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_arrival("readings", gap="6 hours", max_events=4, spawn="read_shop")

# --8<-- [start:tasks]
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


# --8<-- [end:tasks]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run()

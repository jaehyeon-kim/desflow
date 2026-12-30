"""Attributes for each key, builder API: three warehouses report twice, and each names only
the facts that differ from the common ones.

Run it with: python keyed_attributes.py
"""

import itertools

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)

# --8<-- [start:warehouses]
COMMON = {"city": "Sydney", "staff": 4}  # every warehouse, unless it says otherwise
WAREHOUSES = {
    "north": {"city": "Newcastle", "parcels": 120},
    "central": {"staff": 9, "parcels": 300},
    "harbour": {},  # its parcels are drawn below
}


def warehouses(context):
    """Starts one process for each warehouse."""
    # Drawn once for the warehouse, from a random sequence of its own
    sequence = context.sampler.generator("arrivals.warehouses.keys.harbour.parcels")
    drawn = {"parcels": int(sequence.integers(200, 401))}
    task_ids = itertools.count()
    for name, own in WAREHOUSES.items():
        facts = {**COMMON, **drawn, **own}
        context.env.process(report_parcels(context.env, name, facts, task_ids))
    yield context.env.timeout(0)


def report_parcels(env, name, facts, task_ids):
    for _ in range(2):
        yield env.timeout(3600)
        value = {"warehouse": name, **facts}
        task_id = next(task_ids)
        env.publish_event(name, value, task="report_parcels", instance=task_id)
        env.stats.task_finished("report_parcels", task_id)


app.add_process(warehouses)
# --8<-- [end:warehouses]

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="3 hours")

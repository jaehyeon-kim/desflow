"""Attributes for each key, low-level API: three warehouses report twice, and each names
only the facts that differ from the common ones.

Run it with: python keyed_attributes_low_level.py
"""

import itertools

from desflow import ConsoleEgress, SimParameter, SimulationContext

# --8<-- [start:warehouses]
COMMON = {"city": "Sydney", "staff": 4}  # every warehouse, unless it says otherwise
WAREHOUSES = {
    "north": {"city": "Newcastle", "parcels": 120},
    "central": {"staff": 9, "parcels": 300},
    "harbour": {},  # its parcels are drawn below
}


def report_parcels(env, name, facts, task_ids):
    for _ in range(2):
        yield env.timeout(3600)
        value = {"warehouse": name, **facts}
        task_id = next(task_ids)
        env.publish_event(name, value, task="report_parcels", instance=task_id)
        env.stats.task_finished("report_parcels", task_id)


def model(env, sampler):
    """Starts one process for each warehouse."""
    env.registry.register_sim_parameter(SimParameter(sim_id="Shop"))
    # Drawn once for the warehouse, from a random sequence of its own
    sequence = sampler.generator("arrivals.warehouses.keys.harbour.parcels")
    drawn = {"parcels": int(sequence.integers(200, 401))}
    task_ids = itertools.count()
    return [
        env.process(report_parcels(env, name, {**COMMON, **drawn, **own}, task_ids))
        for name, own in WAREHOUSES.items()
    ]


# --8<-- [end:warehouses]

app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="3 hours")

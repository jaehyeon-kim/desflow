"""Random incidents, low-level API: a slow label printer, and a bench out of order.

Run it with: python incidents_low_level.py
"""

import itertools

from desflow import (
    CapacityConfig,
    ConsoleEgress,
    DistributionConfig,
    DynamicResource,
    IncidentConfig,
    SimParameter,
    SimulationContext,
    run_incident,
)

# --8<-- [start:incidents]
slow = IncidentConfig(
    targets=["Shop.service.packing"],
    every=DistributionConfig(dist="exponential", mean=10800),
    lasts=DistributionConfig(dist="lognormal", mean=1200, std=600),
    factor=5,  # each order takes five times as long
    record={"cause": "label printer"},
)
bench_down = IncidentConfig(
    targets=["Shop.resources.north.current_cap", "Shop.resources.south.current_cap"],
    hits=1,  # one of the two, drawn each time
    every=DistributionConfig(dist="exponential", mean=14400),
    lasts=DistributionConfig(dist="uniform", low=900, high=2700),
    value=1,
)
PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        "north_orders": DistributionConfig(dist="exponential", mean=60),
        "south_orders": DistributionConfig(dist="exponential", mean=60),
    },
    service={"packing": DistributionConfig(dist="exponential", mean=40)},
    resources={
        "north": CapacityConfig(current_cap=2, max_cap=2),
        "south": CapacityConfig(current_cap=2, max_cap=2),
    },
    incidents={"slow_packing": slow, "bench_down": bench_down},
)


def start_incidents(env, sampler):
    for name, incident in PARAMS.incidents.items():
        # Its timer alone does not keep a run going
        env.start_internal(run_incident(env, "Shop", name, incident, sampler))


# --8<-- [end:incidents]


def pack(env, sampler, packers, hall, key, task_id):
    """One order: it waits for a packer of its hall, and is packed."""
    path = "Shop.service.packing"
    task = f"pack_{hall}"

    def publish(value):
        env.publish_event(key, value, task=task, instance=task_id)

    step = {"path_id": path, "sim_id": "Shop", "service": "packing"}
    publish({**step, "status": "queued"})
    env.stats.task_queued(task, task_id)
    with packers.request() as request:
        yield request
        publish({**step, "status": "started"})
        env.stats.task_started(task, task_id)
        yield env.timeout(sampler.sample(env.registry.get_config(path)))
        publish({"event_type": "order_packed", "hall": hall})
        env.stats.task_finished(task, task_id)


def orders(env, sampler, hall):
    packers = DynamicResource(env, "Shop", hall)
    gap = env.registry.get_config(f"Shop.arrival.{hall}_orders")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        key = f"{hall}_orders-{task_id + 1}"
        env.process(pack(env, sampler, packers, hall, key, task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    start_incidents(env, sampler)
    return [env.process(orders(env, sampler, hall)) for hall in ("north", "south")]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=2)
app.add_low_level(model)

if __name__ == "__main__":
    # The labels only: the start and the end of each incident with a record
    app.add_egress(ConsoleEgress(format="json"), when="labels")
    app.run(until="24 h")

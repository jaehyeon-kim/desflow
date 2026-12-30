"""A Task: orders are packed and labelled, and returns are logged.

Run it with: python pack_orders_low_level.py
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
    arrival={
        "orders": DistributionConfig(dist="exponential", rate=0.2),
        "returns": DistributionConfig(dist="exponential", rate=0.1),
    },
    service={
        "packing": DistributionConfig(dist="normal", mean=4, std=1),
        "labelling": DistributionConfig(dist="constant", value=2),
    },
    resources={"packers": CapacityConfig(current_cap=1, max_cap=3)},
)


# --8<-- [start:task]
def pack_order_process(env, sampler, packers, key, task_id, label_ids):
    """What @app.task does, by hand."""
    path_id = "Shop.service.packing"

    def publish(value):
        env.publish_event(key, value, task="pack_order", instance=task_id)

    publish(
        {"path_id": path_id, "sim_id": "Shop", "service": "packing", "status": "queued"}
    )
    with packers.request() as request:
        yield request
        publish(
            {
                "path_id": path_id,
                "sim_id": "Shop",
                "service": "packing",
                "status": "started",
            }
        )
        payload = {"event_type": "order_packed"}
        yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
        publish(payload)
    # next: print_label, a new instance for the same order
    yield from print_label_process(env, sampler, key, next(label_ids))


# --8<-- [end:task]


# --8<-- [start:timed-step]
def print_label_process(env, sampler, key, task_id):
    """A timed step: started at once, with no queued event."""
    path_id = "Shop.service.labelling"

    def publish(value):
        env.publish_event(key, value, task="print_label", instance=task_id)

    publish(
        {
            "path_id": path_id,
            "sim_id": "Shop",
            "service": "labelling",
            "status": "started",
        }
    )
    yield env.timeout(sampler.sample(env.registry.get_config(path_id)))
    publish({"event_type": "label_printed"})


# --8<-- [end:timed-step]


# --8<-- [start:arrival]
def orders_process(env, sampler, packers):
    """What an arrival with spawn does, by hand."""
    gap = env.registry.get_config("Shop.arrival.orders")
    label_ids = itertools.count()
    task_id = 0
    while True:
        yield env.timeout(sampler.sample(gap))
        key = f"orders-{task_id + 1}"
        env.process(pack_order_process(env, sampler, packers, key, task_id, label_ids))
        task_id += 1


# --8<-- [end:arrival]


def returns_process(env, sampler):
    """A return takes no time: it only publishes a record."""
    gap = env.registry.get_config("Shop.arrival.returns")
    for number in itertools.count(1):
        yield env.timeout(sampler.sample(gap))
        env.publish_event(f"returns-{number}", {"event_type": "return_logged"})


def deliveries_process(env, sampler, packers):
    """An order every 30 s: nine in ten are standard, one is express."""
    # The random stream that the YAML and the Builder file draw from
    stream = sampler.generator("tasks.pack_with_delivery.payload.delivery")
    for number in itertools.count(1):
        yield env.timeout(30)
        env.process(pack_with_delivery(env, sampler, packers, number, stream))


def pack_with_delivery(env, sampler, packers, number, stream):
    with packers.request() as request:
        yield request
        packing = env.registry.get_config("Shop.service.packing")
        yield env.timeout(sampler.sample(packing))
        delivery = "standard" if stream.random() < 0.9 else "express"
        packed = {"event_type": "order_packed", "delivery": delivery}
        env.publish_event(f"deliveries-{number}", packed)


def model(env, sampler):
    """Builds the shop in the environment it is given."""
    env.registry.register_sim_parameter(PARAMS)
    packers = DynamicResource(env, "Shop", "packers")
    # --8<-- [start:start]
    env.process(orders_process(env, sampler, packers))  # start each loop once
    env.process(returns_process(env, sampler))
    # --8<-- [end:start]
    env.process(deliveries_process(env, sampler, packers))


# The desflow commands read this context
app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="3 min")

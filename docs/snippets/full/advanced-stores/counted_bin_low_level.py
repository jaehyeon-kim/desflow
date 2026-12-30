"""A bin of parcel labels that counts how often it is filled, low-level API.

Each order takes a label, and 4 labels are added every 20 seconds.
Run it with: python counted_bin_low_level.py
"""

import itertools

from desflow import (
    ConsoleEgress,
    ContainerBase,
    ContainerConfig,
    DistributionConfig,
    DynamicContainer,
    SimParameter,
    SimulationContext,
)

PARAMS = SimParameter(
    sim_id="Shop",
    arrival={
        # An order every 5 seconds on average
        "orders": DistributionConfig(dist="exponential", rate=0.2),
        "refills": DistributionConfig(dist="constant", value=20),
    },
    containers={"labels": ContainerConfig(current_cap=10, max_cap=10, level=10)},
)


class CountedBin(ContainerBase):
    """A container that counts the puts it grants."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.restocks = 0

    def _do_put(self, event):
        granted = super()._do_put(event)
        if event.triggered:
            self.restocks += 1
            event.env.publish_telemetry("Shop.restocks", self.restocks)
        return granted


def print_label(env, labels, key, task_id):
    def publish(value):
        env.publish_event(key, value, task="print_label", instance=task_id)

    publish({"status": "queued"})
    env.stats.task_queued("print_label", task_id)
    yield labels.get(1)
    publish({"status": "started"})
    env.stats.task_started("print_label", task_id)
    publish({"event_type": "label_printed"})
    env.stats.task_finished("print_label", task_id)


def add_labels(env, labels, key, task_id):
    yield labels.put(4)  # waits until there is room for 4 labels
    value = {"event_type": "labels_added"}
    env.publish_event(key, value, task="add_labels", instance=task_id)
    env.stats.task_finished("add_labels", task_id)


def arrivals(env, sampler, labels, name, task):
    gap = env.registry.get_config(f"Shop.arrival.{name}")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        env.process(task(env, labels, f"{name}-{task_id + 1}", task_id))


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    # --8<-- [start:build]
    labels = DynamicContainer(env, "Shop", "labels", type=CountedBin)
    # --8<-- [end:build]
    return [
        env.process(arrivals(env, sampler, labels, "orders", print_label)),
        env.process(arrivals(env, sampler, labels, "refills", add_labels)),
    ]


app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until="2 min")

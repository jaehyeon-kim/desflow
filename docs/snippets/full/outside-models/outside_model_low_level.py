"""A shop shows each visitor the products that another program recommends for the
visitor's group, low-level API. A message on the Kafka topic shop-models replaces the
products of one group while the shop runs.

Needs the kafka extra and a broker: odctl up kafka-lite.
Run it with: python outside_model_low_level.py
"""

import itertools

from desflow import (
    ConsoleEgress,
    DistributionConfig,
    DynamicRealtimeEnvironment,
    KafkaIngress,
    Sampler,
    SimParameter,
    SimulationContext,
)

# --8<-- [start:models]
# What the other program recommends to each group, the best product first
RECOMMENDED = {
    "students": ["backpack", "lamp", "mug"],
    "families": ["board_game", "lunch_box", "mug"],
}
# --8<-- [end:models]

# --8<-- [start:model]
PARAMS = SimParameter(
    sim_id="Shop",
    arrival={"visits": DistributionConfig(dist="constant", value=0.5)},
    variables={"recommended": RECOMMENDED},
)


def visits(env, sampler):
    gap = env.registry.get_config("Shop.arrival.visits")
    # One random sequence for the groups and one for the clicks, as in the blueprint
    groups = sampler.generator("tasks.show_products.vars.group")
    clicks = sampler.generator("tasks.show_products.payload.clicked")
    for task_id in itertools.count():
        yield env.timeout(sampler.sample(gap))
        group = ["students", "families"][groups.integers(2)]
        # The newest products for this visitor's group
        recommended = env.registry.get("Shop.variables.recommended").value
        clicked = bool(clicks.random() < 0.3)
        value = {"group": group, "shown": recommended[group], "clicked": clicked}
        key = f"visits-{task_id + 1}"
        env.publish_event(key, value, task="show_products", instance=task_id)
        env.stats.task_finished("show_products", task_id)


def model(env, sampler):
    """Builds the shop in the environment it is given, and returns its arrivals."""
    env.registry.register_sim_parameter(PARAMS)
    return [env.process(visits(env, sampler))]


# --8<-- [end:model]

# The desflow commands run this context, which has no connector of its own
app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_low_level(model)

if __name__ == "__main__":
    # --8<-- [start:connectors]
    env = DynamicRealtimeEnvironment(factor=1)
    env.setup_egress([ConsoleEgress(format="json")])
    env.setup_ingress([KafkaIngress("shop-models", "127.0.0.1:9092")])
    model(env, Sampler(seed=42))
    # --8<-- [end:connectors]
    try:
        env.run(until=30)
    finally:
        env.teardown()

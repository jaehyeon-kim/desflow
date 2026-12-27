"""The shop of outside_model.yaml in Python, builder and low-level: each visitor is shown
the products that another program recommends for the visitor's group.

Without Kafka, the script runs both forms unpaced and changes one group by hand.
"""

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


def builder(factor=1, kafka=True):
    # --8<-- [start:builder]
    app = (
        SimulationContext(sim_id="Shop", factor=factor, random_seed=42)
        .add_variable("recommended", RECOMMENDED)
        .add_arrival("visits", dist="constant", value=0.5, spawn="show_products")
        .add_egress(ConsoleEgress(format="json"))
    )
    if kafka:
        app.add_ingress(KafkaIngress("shop-models", "127.0.0.1:9092"))

    @app.task()
    def show_products(task_id, context):
        rng = context.sampler.rng
        group = str(rng.choice(["students", "families"]))
        # The newest products for this visitor's group
        recommended = context.env.registry.get("Shop.variables.recommended").value
        return {
            "group": group,
            "shown": recommended[group],
            "clicked": bool(rng.random() < 0.3),
        }

    # --8<-- [end:builder]
    return app


# --8<-- [start:low-level]
def visits(env, sampler):
    gap = env.registry.get_config("Shop.arrival.visits")
    number = 0
    while True:
        yield env.timeout(sampler.sample(gap))
        number += 1
        group = str(sampler.rng.choice(["students", "families"]))
        # The newest products for this visitor's group
        recommended = env.registry.get("Shop.variables.recommended").value
        clicked = bool(sampler.rng.random() < 0.3)
        value = {"group": group, "shown": recommended[group], "clicked": clicked}
        env.publish_event(f"visits-{number}", value)


def low_level(factor=1, kafka=True):
    env = DynamicRealtimeEnvironment(factor=factor)
    env.registry.register_sim_parameter(
        SimParameter(
            sim_id="Shop",
            arrival={"visits": DistributionConfig(dist="constant", value=0.5)},
            variables={"recommended": RECOMMENDED},
        )
    )
    env.setup_egress([ConsoleEgress(format="json")])
    if kafka:
        env.setup_ingress([KafkaIngress("shop-models", "127.0.0.1:9092")])
    env.process(visits(env, Sampler(seed=42)))
    return env


# --8<-- [end:low-level]

if __name__ == "__main__":
    app = builder(factor=0, kafka=False)
    app.add_step(10, "Shop.variables.recommended", ["mug", "lamp"], key="students")
    app.run(until=20)
    env = low_level(factor=0, kafka=False)
    try:
        env.run(until=20)
    finally:
        env.teardown()
